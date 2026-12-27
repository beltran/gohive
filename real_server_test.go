package gohive

// Tests that have to pass with every server: Hive, Spark, Kyuubi, Flink and Impala. To run them:
//   bash scripts/servers.sh spark

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// openRealServer connects to the server that is being tested. change can be nil.
func openRealServer(t *testing.T, change func(*ConnectConfiguration)) *Cursor {
	t.Helper()
	address := os.Getenv("SERVER_ADDRESS")
	if address == "" {
		t.Skip("it needs a real server, see scripts/servers.sh")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	configuration := NewConnectConfiguration()
	configuration.TransportMode = os.Getenv("TRANSPORT")
	if change != nil {
		change(configuration)
	}
	conn, err := Connect(host, number, os.Getenv("AUTH"), configuration)
	if err != nil {
		t.Fatal(err)
	}
	cursor := conn.Cursor()
	t.Cleanup(func() {
		cursor.Close()
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return cursor
}

// impalaOptions makes Impala check after each row if the query was cancelled, and reply without rows after 100 ms if
// there aren't any yet, instead of 10 seconds.
func impalaOptions(configuration *ConnectConfiguration) {
	if os.Getenv("SERVER") == "impala" {
		configuration.HiveConfiguration = map[string]string{"BATCH_SIZE": "1", "FETCH_ROWS_TIMEOUT_MS": "100"}
	}
}

// slow is an expression that takes a while, so a statement with it isn't ready immediately.
func slow(duration time.Duration) string {
	if os.Getenv("SERVER") == "impala" {
		return fmt.Sprintf("sleep(%d)", duration.Milliseconds())
	}
	return fmt.Sprintf("reflect('java.lang.Thread', 'sleep', CAST(%d AS BIGINT))", duration.Milliseconds())
}

// slowQuery returns one row.
func slowQuery(duration time.Duration) string {
	if os.Getenv("SERVER") == "impala" {
		// It can only cancel between groups of rows, so one long sleep would have to end
		rows := strings.Repeat(", (1)", int(duration/(100*time.Millisecond))-1)
		return "SELECT count(sleep(100)) FROM (VALUES (1)" + rows + ") t"
	}
	return "SELECT count(a) FROM (SELECT " + slow(duration) + " AS a) t"
}

func slowInsert(table string, duration time.Duration) string {
	return "INSERT INTO " + table + " SELECT CASE WHEN " + slow(duration) + " IS NULL THEN 1 ELSE 2 END, 'a'"
}

func mustExec(t *testing.T, cursor *Cursor, statement string) {
	t.Helper()
	if cursor.Exec(background, statement); cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
}

func newTable(t *testing.T, cursor *Cursor) string {
	t.Helper()
	table := fmt.Sprintf("real_server_%d", time.Now().UnixNano())
	mustExec(t, cursor, "CREATE TABLE "+table+" (id INT, name STRING)")
	t.Cleanup(func() { cursor.Exec(background, "DROP TABLE "+table) })
	return table
}

func expectCount(t *testing.T, cursor *Cursor, table string, expected int64) {
	t.Helper()
	mustExec(t, cursor, "SELECT count(*) FROM "+table)
	var count int64
	if cursor.FetchOne(background, &count); cursor.Err != nil || count != expected {
		t.Errorf("got %d rows, want %d, error: %v", count, expected, cursor.Err)
	}
}

func TestRealServerTypes(t *testing.T) {
	cursor := openRealServer(t, nil)
	types := []struct {
		name, value string
		expected    interface{}
	}{
		{"BOOLEAN", "true", true},
		{"TINYINT", "-8", int8(-8)},
		{"SMALLINT", "-16", int16(-16)},
		{"INT", "-32", int32(-32)},
		{"BIGINT", "-64", int64(-64)},
		{"FLOAT", "0.5", 0.5},
		{"DOUBLE", "-0.25", -0.25},
		{"DECIMAL(10,2)", "1.25", "1.25"},
		{"STRING", "'año'", "año"},
		{"DATE", "'2026-12-27'", "2026-12-27"},
		{"TIMESTAMP", "'2026-12-27 10:20:30'", "2026-12-27 10:20:30"},
		{"BINARY", "'ab'", []byte("ab")},
	}
	var expressions []string
	for i, column := range types {
		expressions = append(expressions, fmt.Sprintf("CAST(%s AS %s) AS value%d, CAST(NULL AS %s) AS null%d", column.value, column.name, i, column.name, i))
	}
	mustExec(t, cursor, "SELECT "+strings.Join(expressions, ", "))
	description := cursor.Description()
	if cursor.Err != nil || len(description) != 2*len(types) {
		t.Fatalf("got the columns %v, error: %v", description, cursor.Err)
	}
	row := cursor.RowMap(background)
	if cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
	for i, column := range types {
		value, null := row[fmt.Sprintf("value%d", i)], row[fmt.Sprintf("null%d", i)]
		if !reflect.DeepEqual(value, column.expected) || null != nil {
			t.Errorf("%s: got %#v and %#v, want %#v and nil", column.name, value, null, column.expected)
		}
		if column.name == "TINYINT" && os.Getenv("SERVER") == "flink" {
			continue // Flink says that it's BINARY
		}
		if name, _, _ := strings.Cut(column.name, "("); description[2*i][1] != name+"_TYPE" {
			t.Errorf("%s: the type is %s", column.name, description[2*i][1])
		}
	}
	if cursor.HasMore(background) || cursor.Err != nil {
		t.Errorf("expected only one row, error: %v", cursor.Err)
	}
}

// The rows need several requests.
func TestRealServerRows(t *testing.T) {
	const total = 2500
	cursor := openRealServer(t, func(configuration *ConnectConfiguration) { configuration.FetchSize = 1000 })
	table := newTable(t, cursor)
	values := make([]string, total)
	for id := range values {
		values[id] = fmt.Sprintf("(%d, 'name %d')", id, id)
		if id%3 == 0 {
			values[id] = fmt.Sprintf("(%d, NULL)", id)
		}
	}
	mustExec(t, cursor, "INSERT INTO "+table+" VALUES "+strings.Join(values, ", "))
	mustExec(t, cursor, "SELECT id, name FROM "+table+" ORDER BY id")
	read := 0
	for ; cursor.HasMore(background); read++ {
		var id int32
		name := new(string)
		if cursor.FetchOne(background, &id, &name); cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		if int(id) != read || (name == nil) != (read%3 == 0) || (name != nil && *name != fmt.Sprintf("name %d", read)) {
			t.Fatalf("row %d: got the id %d", read, id)
		}
	}
	if cursor.Err != nil || read != total {
		t.Errorf("got %d rows, want %d, error: %v", read, total, cursor.Err)
	}
}

// Some servers reply before the statement has finished, and closing it then cancels it.
func TestRealServerExecWaits(t *testing.T) {
	cursor := openRealServer(t, nil)
	table := newTable(t, cursor)
	mustExec(t, cursor, slowInsert(table, time.Second))
	expectCount(t, cursor, table, 1)
}

// Each server replies something different to these statements. Impala even returns a row.
func TestRealServerStatementsWithoutRows(t *testing.T) {
	cursor := openRealServer(t, nil)
	table := newTable(t, cursor)
	for _, async := range []bool{false, true} {
		for _, statement := range []string{
			"CREATE TABLE IF NOT EXISTS " + table + " (id INT, name STRING)",
			"INSERT INTO " + table + " VALUES (1, 'a')",
		} {
			cursor.Execute(background, statement, async)
			if cursor.Err == nil && async {
				cursor.WaitForCompletion(background)
			}
			if cursor.Err == nil {
				cursor.HasMore(background)
			}
			if cursor.Err != nil {
				t.Errorf("async=%v, %s: %v", async, statement, cursor.Err)
			}
		}
	}
	expectCount(t, cursor, table, 2)
}

func TestRealServerSlowQuery(t *testing.T) {
	cursor := openRealServer(t, impalaOptions)
	for _, async := range []bool{false, true} {
		start := time.Now()
		cursor.Execute(background, slowQuery(time.Second), async)
		if cursor.Err == nil && async && os.Getenv("SERVER") != "impala" {
			cursor.WaitForCompletion(background) // Fetching before that is an error in the other servers
		}
		if cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		if !cursor.HasMore(background) || cursor.Err != nil {
			t.Errorf("async=%v: expected a row, error: %v", async, cursor.Err)
		}
		if elapsed := time.Since(start); elapsed < time.Second {
			t.Errorf("async=%v: it should take 1 second, not %v", async, elapsed)
		}
	}
}

func TestRealServerContext(t *testing.T) {
	cursor := openRealServer(t, impalaOptions)
	statement := slowQuery(time.Minute)
	if os.Getenv("SERVER") == "flink" {
		// Its queries finish immediately, and it doesn't reply to the request for the rows until there are some
		statement = slowInsert(newTable(t, cursor), time.Minute)
	}
	ctx, cancel := context.WithTimeout(background, 2*time.Second)
	defer cancel()
	start := time.Now()
	if cursor.Exec(ctx, statement); !errors.Is(cursor.Err, context.DeadlineExceeded) {
		t.Errorf("got error %v, want %v", cursor.Err, context.DeadlineExceeded)
	}
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Errorf("it returned after %v", elapsed)
	}
	mustExec(t, cursor, "SELECT 1")
}

func TestRealServerCancel(t *testing.T) {
	cursor := openRealServer(t, impalaOptions)
	cursor.Execute(background, slowQuery(time.Minute), true)
	if cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
	start := time.Now()
	if cursor.Cancel(); cursor.Err != nil {
		t.Error(cursor.Err)
	}
	mustExec(t, cursor, "SELECT 1")
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Errorf("the next query finished after %v", elapsed)
	}
}

func TestRealServerErrors(t *testing.T) {
	cursor := openRealServer(t, nil)
	for _, async := range []bool{false, true} {
		cursor.Execute(background, "SELECT * FROM missing_table", async)
		if cursor.Err == nil {
			cursor.WaitForCompletion(background)
		}
		expectError(t, cursor.Err, "missing_table")
	}
	mustExec(t, cursor, "SELECT 1")
}

func TestRealServerDatabase(t *testing.T) {
	const name = "real_server_database_v1" // The tests of v2 run at the same time
	mustExec(t, openRealServer(t, nil), "CREATE DATABASE IF NOT EXISTS "+name)
	cursor := openRealServer(t, func(configuration *ConnectConfiguration) { configuration.Database = name })
	mustExec(t, cursor, "SELECT current_database()")
	var current string
	if cursor.FetchOne(background, &current); cursor.Err != nil || current != name {
		t.Errorf("got %q, want %q, error: %v", current, name, cursor.Err)
	}
	mustExec(t, cursor, "USE default") // Impala doesn't drop the database that is being used
	mustExec(t, cursor, "DROP DATABASE "+name)
}

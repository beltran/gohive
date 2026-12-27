package gohive

// Tests that have to pass with every server: Hive, Spark, Kyuubi, Flink and Impala. To run them:
//   bash scripts/servers.sh spark

import (
	"context"
	"database/sql"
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
func openRealServer(t *testing.T, change func(*Config)) *sql.DB {
	t.Helper()
	address := os.Getenv("SERVER_ADDRESS")
	if address == "" {
		t.Skip("it needs a real server, see scripts/servers.sh")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{Host: host, Auth: os.Getenv("AUTH"), TransportMode: os.Getenv("TRANSPORT")}
	if config.Port, err = strconv.Atoi(port); err != nil {
		t.Fatal(err)
	}
	if change != nil {
		change(&config)
	}
	db := OpenDB(config)
	t.Cleanup(func() { db.Close() })
	return db
}

// impalaOptions makes Impala check after each row if the query was cancelled, and reply without rows after 100 ms if
// there aren't any yet, instead of 10 seconds.
func impalaOptions(config *Config) {
	if os.Getenv("SERVER") == "impala" {
		config.HiveConfiguration = map[string]string{"BATCH_SIZE": "1", "FETCH_ROWS_TIMEOUT_MS": "100"}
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

func mustExec(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	if _, err := db.Exec(statement); err != nil {
		t.Fatal(err)
	}
}

func newTable(t *testing.T, db *sql.DB) string {
	t.Helper()
	table := fmt.Sprintf("real_server_%d", time.Now().UnixNano())
	mustExec(t, db, "CREATE TABLE "+table+" (id INT, name STRING)")
	t.Cleanup(func() { db.Exec("DROP TABLE " + table) })
	return table
}

func TestRealServerTypes(t *testing.T) {
	db := openRealServer(t, nil)
	types := []struct {
		name, value string
		expected    any
	}{
		{"BOOLEAN", "true", true},
		{"TINYINT", "-8", int64(-8)},
		{"SMALLINT", "-16", int64(-16)},
		{"INT", "-32", int64(-32)},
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
	for _, column := range types {
		for _, value := range []string{column.value, "NULL"} {
			expressions = append(expressions, fmt.Sprintf("CAST(%s AS %s)", value, column.name))
		}
	}
	rows, err := db.Query("SELECT " + strings.Join(expressions, ", "))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.ColumnTypes()
	if err != nil || len(columns) != len(expressions) {
		t.Fatalf("got %d columns, error: %v", len(columns), err)
	}
	got, pointers := make([]any, len(columns)), make([]any, len(columns))
	for i := range got {
		pointers[i] = &got[i]
	}
	if !rows.Next() {
		t.Fatalf("there are no rows, error: %v", rows.Err())
	}
	if err := rows.Scan(pointers...); err != nil {
		t.Fatal(err)
	}
	for i, column := range types {
		if value, null := got[2*i], got[2*i+1]; !reflect.DeepEqual(value, column.expected) || null != nil {
			t.Errorf("%s: got %#v and %#v, want %#v and nil", column.name, value, null, column.expected)
		}
		if column.name == "TINYINT" && os.Getenv("SERVER") == "flink" {
			continue // Flink says that it's BINARY
		}
		if name, _, _ := strings.Cut(column.name, "("); columns[2*i].DatabaseTypeName() != name {
			t.Errorf("%s: the type is %s", column.name, columns[2*i].DatabaseTypeName())
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Errorf("expected only one row, error: %v", rows.Err())
	}
}

// The rows need several requests.
func TestRealServerRows(t *testing.T) {
	const total = 2500
	db := openRealServer(t, func(config *Config) { config.FetchSize = 1000 })
	table := newTable(t, db)
	values := make([]string, total)
	for id := range values {
		values[id] = fmt.Sprintf("(%d, 'name %d')", id, id)
		if id%3 == 0 {
			values[id] = fmt.Sprintf("(%d, NULL)", id)
		}
	}
	mustExec(t, db, "INSERT INTO "+table+" VALUES "+strings.Join(values, ", "))
	rows, err := db.Query("SELECT id, name FROM " + table + " ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	read := 0
	for ; rows.Next(); read++ {
		var id int
		var name sql.NullString
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		if expected := fmt.Sprintf("name %d", id); id != read || name.Valid != (id%3 != 0) || (name.Valid && name.String != expected) {
			t.Fatalf("row %d: got %d, %v", read, id, name)
		}
	}
	if rows.Err() != nil || read != total {
		t.Errorf("got %d rows, want %d, error: %v", read, total, rows.Err())
	}
}

func TestRealServerRowsAffected(t *testing.T) {
	db := openRealServer(t, nil)
	var version string
	if os.Getenv("SERVER") == "hive" {
		if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
			t.Fatal(err)
		}
	}
	result, err := db.Exec("INSERT INTO " + newTable(t, db) + " VALUES (1, 'a'), (2, 'b'), (3, NULL)")
	if err != nil {
		t.Fatal(err)
	}
	affected, err := result.RowsAffected()
	if !strings.HasPrefix(version, "4.") {
		expectUnsupported(t, err, "how many rows were affected")
	} else if err != nil || affected != 3 {
		t.Errorf("got %d rows, want 3, error: %v", affected, err)
	}
}

// Some servers reply before the statement has finished, and closing it then cancels it.
func TestRealServerExecWaits(t *testing.T) {
	db := openRealServer(t, nil)
	table := newTable(t, db)
	mustExec(t, db, slowInsert(table, time.Second))
	var count int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 1 {
		t.Errorf("got %d rows, want 1, error: %v", count, err)
	}
}

// Each server replies something different to these statements. Impala even returns a row.
func TestRealServerQueryWithoutRows(t *testing.T) {
	db := openRealServer(t, nil)
	table := newTable(t, db)
	for _, statement := range []string{
		"CREATE TABLE IF NOT EXISTS " + table + " (id INT, name STRING)",
		"INSERT INTO " + table + " VALUES (1, 'a')",
	} {
		rows, err := db.Query(statement)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
		}
		if rows.Err() != nil {
			t.Errorf("%s: %v", statement, rows.Err())
		}
		rows.Close()
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 1 {
		t.Errorf("got %d rows, want 1, error: %v", count, err)
	}
}

func TestRealServerSlowQuery(t *testing.T) {
	db := openRealServer(t, impalaOptions)
	var count int
	start := time.Now()
	if err := db.QueryRow(slowQuery(time.Second)).Scan(&count); err != nil {
		t.Error(err)
	}
	if elapsed := time.Since(start); elapsed < time.Second {
		t.Errorf("it should take 1 second, not %v", elapsed)
	}
}

func TestRealServerContext(t *testing.T) {
	db := openRealServer(t, impalaOptions)
	db.SetMaxOpenConns(1)
	table := newTable(t, db)
	for name, run := range map[string]func(ctx context.Context) error{
		"query": func(ctx context.Context) error {
			var count int
			return db.QueryRowContext(ctx, slowQuery(time.Minute)).Scan(&count)
		},
		"exec": func(ctx context.Context) error {
			_, err := db.ExecContext(ctx, slowInsert(table, time.Minute))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			start := time.Now()
			if err := run(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
			}
			if elapsed := time.Since(start); elapsed > 15*time.Second {
				t.Errorf("it returned after %v", elapsed)
			}
			var one int
			if err := db.QueryRow("SELECT 1").Scan(&one); err != nil || one != 1 {
				t.Errorf("the next query should work, got %d, error: %v", one, err)
			}
		})
	}
}

func TestRealServerErrors(t *testing.T) {
	db := openRealServer(t, nil)
	_, err := db.Query("SELECT * FROM missing_table")
	expectError(t, err, "missing_table")
	server := os.Getenv("SERVER")
	state := map[string]string{"hive": "42S02", "spark": "42P01", "impala": "HY000"}[server] // The others don't send it
	var hiveErr HiveError
	if !errors.As(err, &hiveErr) || hiveErr.SQLState != state || (server == "hive" && hiveErr.ErrorCode != 10001) {
		t.Errorf("it should be a HiveError with the SQLSTATE %q: %#v", state, err)
	}
	if server != "flink" && !strings.Contains(hiveErr.Message, "missing_table") { // Flink only says it in the details
		t.Errorf("the message doesn't have the table: %s", hiveErr.Message)
	}
	_, err = db.Exec("INSERT INTO missing_table VALUES (1)")
	expectError(t, err, "missing_table")
	if err := db.Ping(); err != nil {
		t.Errorf("the connection should still work: %v", err)
	}
}

func TestRealServerDatabase(t *testing.T) {
	const name = "real_server_database_v2" // The tests of v1 run at the same time
	db := openRealServer(t, nil)
	mustExec(t, db, "CREATE DATABASE IF NOT EXISTS "+name)
	defer db.Exec("DROP DATABASE " + name)
	var current string
	err := openRealServer(t, func(config *Config) { config.Database = name }).QueryRow("SELECT current_database()").Scan(&current)
	if err != nil || current != name {
		t.Errorf("got %q, want %q, error: %v", current, name, err)
	}
	err = openRealServer(t, func(config *Config) { config.Database = "missing_database" }).Ping()
	expectError(t, err, "missing_database")
}

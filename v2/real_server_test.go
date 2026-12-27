package gohive

// Tests that have to pass with every server: Hive, Spark, Kyuubi, Flink and Impala. To run them:
//   bash scripts/servers.sh spark

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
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

func TestRealServerColumnSizes(t *testing.T) {
	rows, err := openRealServer(t, nil).Query("SELECT CAST('1' AS DECIMAL(10,2)), CAST('a' AS VARCHAR(20)), CAST('a' AS CHAR(3)), CAST('a' AS STRING), 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	hasPrecision, varchar, char := true, int64(20), int64(3)
	switch os.Getenv("SERVER") {
	case "spark", "kyuubi":
		varchar, char = math.MaxInt64, math.MaxInt64 // They are STRING
	case "flink":
		hasPrecision, varchar = false, 1 // The length of 'a'
	}
	precision, scale, ok := columns[0].DecimalSize()
	if ok != hasPrecision || (ok && (precision != 10 || scale != 2)) {
		t.Errorf("DECIMAL(10,2): got precision %d and scale %d, %v", precision, scale, ok)
	}
	for i, expected := range map[int]int64{1: varchar, 2: char, 3: math.MaxInt64} {
		if length, ok := columns[i].Length(); !ok || length != expected {
			t.Errorf("column %d: got length %d, want %d, %v", i, length, expected, ok)
		}
	}
	if length, ok := columns[4].Length(); ok {
		t.Errorf("INT: got length %d", length)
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

// All the values have to come back as they were sent.
func TestRealServerParameters(t *testing.T) {
	db := openRealServer(t, nil)
	numbers := []any{int64(0), int64(5), int64(-1), int64(math.MaxInt64), int64(math.MinInt64),
		0.1, -1.5, 0.30000000000000004, -0.43149576573887316, math.MaxFloat64, math.SmallestNonzeroFloat64}
	if os.Getenv("SERVER") != "flink" { // It converts the constants to a type without infinities
		numbers = append(numbers, math.Inf(1), math.Inf(-1))
	}
	pieces := []string{"'", `"`, "`", `\`, "$", "{env:PATH}", "*/", "/*", "--", ";", "?", "%", "_", "\n", "\r", "\t", "u0027", "047", "n", "0", " ", "a", "ñ", "你", "😀"}
	random := rand.New(rand.NewPCG(1, 2)) // It generates the same ones each time
	randomStrings := make([]any, 200)
	for i := range randomStrings {
		text := ""
		for range random.IntN(10) {
			text += pieces[random.IntN(len(pieces))]
		}
		randomStrings[i] = text
	}
	for name, values := range map[string][]any{
		"strings": {"", "it's", `\`, `\'`, `"`, "`", "'; DROP TABLE t; --", "año 你好 😀", "tab\tline\nreturn\r.",
			"${env:PATH} ${hiveconf:hive.version} ${system:user.name}", "$$ $a$", "*/ /* -- ?", `\u0027 \047 \n \% \_ \\`},
		"random":   randomStrings,
		"numbers":  numbers,
		"booleans": {true, false},
		"bytes":    {[]byte("\x00\xff'"), []byte("abc")},
	} {
		t.Run(name, func(t *testing.T) {
			got, pointers := make([]any, len(values)), make([]any, len(values))
			for i := range got {
				pointers[i] = &got[i]
			}
			if err := db.QueryRow("SELECT "+strings.Repeat("?, ", len(values)-1)+"?", values...).Scan(pointers...); err != nil {
				t.Fatal(err)
			}
			for i, value := range values {
				if text, ok := got[i].(string); ok && name == "bytes" {
					got[i] = []byte(text) // In Impala it's a STRING
				}
				if !reflect.DeepEqual(got[i], value) {
					t.Errorf("got %#v, want %#v", got[i], value)
				}
			}
		})
	}

	var difference int
	var null, day sql.NullString
	var nan float64
	date := time.Date(2026, 12, 27, 11, 20, 30, 123456000, time.FixedZone("", 3600))
	err := db.QueryRow("SELECT 5-?, CAST(? AS STRING), ?, CAST(? AS STRING)", -1, nil, math.NaN(), date).Scan(&difference, &null, &nan, &day)
	day.String = strings.TrimSuffix(day.String, "000") // Impala always writes the nanoseconds
	if err != nil || difference != 6 || null.Valid || !math.IsNaN(nan) || day.String != "2026-12-27 10:20:30.123456" {
		t.Errorf("got %d, %v, %v and %v, error: %v", difference, null, nan, day, err)
	}
}

func TestRealServerTimes(t *testing.T) {
	madrid, err := time.LoadLocation("Europe/Madrid")
	if err != nil {
		t.Fatal(err)
	}
	db := openRealServer(t, func(config *Config) {
		config.ParseTime, config.Loc = true, madrid
		if os.Getenv("SERVER") == "hive" {
			config.HiveConfiguration = map[string]string{"hive.local.time.zone": "America/New_York"}
		}
	})
	midnight := time.Date(2026, 12, 27, 0, 0, 0, 0, madrid)
	sent := time.Date(2026, 6, 27, 10, 20, 30, 123456000, time.UTC)
	var day, timestamp, received time.Time
	var null sql.NullTime
	var equal bool
	err = db.QueryRow("SELECT CAST('2026-12-27' AS DATE), CAST('2026-12-27 10:20:30.5' AS TIMESTAMP), ?, CAST(NULL AS TIMESTAMP), "+
		"CAST('2026-12-27' AS DATE) = ?", sent, midnight).Scan(&day, &timestamp, &received, &null, &equal)
	if err != nil {
		t.Fatal(err)
	}
	if !day.Equal(midnight) || !timestamp.Equal(midnight.Add(10*time.Hour+20*time.Minute+30500*time.Millisecond)) || null.Valid {
		t.Errorf("got %v, %v and %v", day, timestamp, null)
	}
	if !received.Equal(sent) || !equal {
		t.Errorf("got %v, want %v. The date is equal to midnight: %v", received, sent, equal)
	}
	if os.Getenv("SERVER") == "hive" {
		err := db.QueryRow("SELECT CAST('2026-12-27 10:20:30 UTC' AS TIMESTAMP WITH LOCAL TIME ZONE)").Scan(&received)
		if want := time.Date(2026, 12, 27, 10, 20, 30, 0, time.UTC); err != nil || !received.Equal(want) {
			t.Errorf("got %v, want %v, error: %v", received, want, err)
		}
	}
}

func TestRealServerPreparedStatement(t *testing.T) {
	db := openRealServer(t, nil)
	table := newTable(t, db)
	insert, err := db.Prepare("INSERT INTO " + table + " VALUES (?, ?), (?, '?')")
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Close()
	if _, err := insert.Exec(-1, "it's", 2); err != nil {
		t.Fatal(err)
	}
	query, err := db.Prepare("SELECT id FROM " + table + " WHERE name = ? -- it's ?")
	if err != nil {
		t.Fatal(err)
	}
	defer query.Close()
	for name, expected := range map[string]int{"it's": -1, "?": 2} {
		var id int
		if err := query.QueryRow(name).Scan(&id); err != nil || id != expected {
			t.Errorf("%s: got %d, want %d, error: %v", name, id, expected, err)
		}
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
	db := openRealServer(t, func(config *Config) {
		impalaOptions(config)
		// With a timeout the statement is asynchronous, the other tests without a context are synchronous
		config.SocketTimeout, config.HTTPTimeout = 30*time.Second, 30*time.Second
	})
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

// The setting has to change the reply of the server, and only for one statement.
func TestRealServerSettings(t *testing.T) {
	db := openRealServer(t, nil)
	db.SetMaxOpenConns(1)
	server := os.Getenv("SERVER")
	name, value, statement := "gohive.test", "changed", "SELECT '${hiveconf:gohive.test}'"
	read := func(ctx context.Context) (text string) {
		rows, err := db.QueryContext(ctx, statement)
		if err != nil {
			return err.Error()
		}
		defer rows.Close()
		for rows.Next() {
			columns, _ := rows.Columns()
			got, pointers := make([]sql.NullString, len(columns)), make([]any, len(columns))
			for i := range got {
				pointers[i] = &got[i]
			}
			if err := rows.Scan(pointers...); err != nil {
				t.Error(err)
			}
			text += fmt.Sprint(got)
		}
		return text
	}
	switch server {
	case "impala": // The type of the result depends on it
		name, value, statement = "DECIMAL_V2", "false", "SELECT typeof(CAST(1 AS DECIMAL(5,2)) * CAST(3 AS DECIMAL(5,2)))"
	case "flink": // It's an error
		name, value, statement = "parallelism.default", "wrong", "SELECT 1"
	}
	before := read(context.Background())
	with := read(WithSettings(context.Background(), map[string]string{name: value}))
	after := read(context.Background())
	t.Logf("before: %s, with the setting: %s, after: %s", before, with, after)
	if before != after {
		t.Errorf("the setting is still there: %s", after)
	}
	if changes := server != "spark" && server != "kyuubi"; changes != (with != before) {
		t.Errorf("the setting changes the statement: %v", !changes)
	}
}

func TestRealServerQueryIDAndLogs(t *testing.T) {
	db := openRealServer(t, func(config *Config) { config.FetchSize = 10 })
	table := newTable(t, db)
	var ids, logs []string
	ctx := WithLogs(WithQueryID(context.Background(), func(id string) { ids = append(ids, id) }), func(line string) { logs = append(logs, line) })
	if _, err := db.ExecContext(ctx, slowInsert(table, time.Second)); err != nil {
		t.Fatal(err)
	}
	inserted := len(logs)
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil || count != 1 {
		t.Errorf("got %d rows, want 1, error: %v", count, err)
	}
	t.Logf("IDs: %q, %d and %d lines: %.1000q", ids, inserted, len(logs)-inserted, logs)
	server := os.Getenv("SERVER")
	if expected := map[bool]int{true: 0, false: 2}[server == "flink"]; len(ids) != expected {
		t.Errorf("got the IDs %q", ids)
	}
	if len(ids) == 2 && server != "spark" && ids[0] == ids[1] { // In Spark it's the ID of the session
		t.Error("the IDs are the same")
	}
	if hasLogs := server == "hive" || server == "kyuubi"; hasLogs != (len(logs) > 0) {
		t.Errorf("got %d lines", len(logs))
	}
	if server == "hive" && !strings.Contains(strings.Join(logs, "\n"), ids[0]) {
		t.Errorf("the ID %s isn't in the logs", ids[0])
	}
	if server == "impala" {
		// There's no request for the ID, but its errors have it
		err := db.QueryRowContext(WithSettings(ctx, map[string]string{"MEM_LIMIT": "1"}), "SELECT count(*) FROM "+table).Scan(&count)
		if len(ids) != 3 || err == nil || !strings.Contains(err.Error(), ids[2]) {
			t.Errorf("got the IDs %q, and they should be in the error: %v", ids, err)
		}
	}
}

func TestRealServerTimeout(t *testing.T) {
	db := openRealServer(t, func(config *Config) {
		impalaOptions(config)
		config.ServerTimeout = true
	})
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	// Without the driver cancelling it, only the server can stop the statement
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	err = conn.Raw(func(raw any) error {
		ctx := deadlineOnly{t.Context(), time.Now().Add(2 * time.Second)}
		start := time.Now()
		_, err := raw.(*sqlConnection).ExecContext(ctx, slowQuery(15*time.Second), nil)
		t.Logf("after %v: %v", time.Since(start), err)
		return err
	})
	switch os.Getenv("SERVER") {
	case "impala":
		if err != nil { // It ignores the limit
			t.Error(err)
		}
	case "flink":
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Flink should reject it: %v", err)
		}
	default:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
	}
}

// deadlineOnly is a context with a deadline that doesn't end.
type deadlineOnly struct {
	context.Context
	deadline time.Time
}

func (d deadlineOnly) Deadline() (time.Time, bool) { return d.deadline, true }

// ZOOKEEPER is its address and ZOOKEEPER_NAMESPACE where the server is registered. Its name there only exists inside of
// Docker, but the port is the same outside.
func TestRealServerZooKeeper(t *testing.T) {
	zookeeper := os.Getenv("ZOOKEEPER")
	if zookeeper == "" {
		t.Skip("it needs a server that is registered in ZooKeeper")
	}
	if os.Getenv("SERVER") == "kyuubi" && os.Getenv("TRANSPORT") == "http" {
		t.Skip("Kyuubi only registers its binary port")
	}
	var published []string
	host, _, _ := net.SplitHostPort(os.Getenv("SERVER_ADDRESS"))
	db := openRealServer(t, func(config *Config) {
		*config = Config{
			ZooKeeper: []string{"zookeeper"}, ZooKeeperNamespace: os.Getenv("ZOOKEEPER_NAMESPACE"), TransportMode: config.TransportMode,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				published = append(published, address)
				if address == "zookeeper:2181" {
					return (&net.Dialer{}).DialContext(ctx, network, zookeeper)
				}
				_, port, err := net.SplitHostPort(address)
				if err != nil {
					return nil, err
				}
				return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(host, port))
			},
		}
	})
	var one int
	err := db.QueryRow("SELECT 1").Scan(&one)
	t.Logf("connected to %q", published)
	if err != nil || one != 1 {
		t.Errorf("got %d, error: %v", one, err)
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

package gohive

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/beltran/gohive/v2/hiveserver"
)

// columnsOf returns the reply that describes columns with these types, named "a", "b"... nil is an array.
func columnsOf(types ...*hiveserver.TPrimitiveTypeEntry) *hiveserver.TGetResultSetMetadataResp {
	schema := &hiveserver.TTableSchema{}
	for i, columnType := range types {
		entry := &hiveserver.TTypeEntry{PrimitiveEntry: columnType}
		if columnType == nil {
			entry.ArrayEntry = &hiveserver.TArrayTypeEntry{}
		}
		schema.Columns = append(schema.Columns, &hiveserver.TColumnDesc{
			ColumnName: string(rune('a' + i)),
			Position:   int32(i + 1),
			TypeDesc:   &hiveserver.TTypeDesc{Types: []*hiveserver.TTypeEntry{entry}},
		})
	}
	return &hiveserver.TGetResultSetMetadataResp{Status: okStatus(), Schema: schema}
}

// textHive returns a server that replies to each query with one row, of one column with a text.
func textHive(columnType hiveserver.TTypeId, text string) *fakeHive {
	return &fakeHive{
		onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
			return columnsOf(&hiveserver.TPrimitiveTypeEntry{Type: columnType})
		},
		onFetch: func(int) *hiveserver.TFetchResultsResp {
			rows := intRows(false)
			rows.Results.Columns = []*hiveserver.TColumn{{StringVal: &hiveserver.TStringColumn{Values: []string{text}, Nulls: []byte{0}}}}
			return rows
		},
	}
}

func TestParseTime(t *testing.T) {
	const date, timestamp, withZone = hiveserver.TTypeId_DATE_TYPE, hiveserver.TTypeId_TIMESTAMP_TYPE, hiveserver.TTypeId_TIMESTAMPLOCALTZ_TYPE
	madrid, err := time.LoadLocation("Europe/Madrid")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		columnType hiveserver.TTypeId
		text       string
		expected   any
	}{
		{date, "2026-12-27", time.Date(2026, 12, 27, 0, 0, 0, 0, madrid)},
		{date, "0001-01-01", time.Date(1, 1, 1, 0, 0, 0, 0, madrid)},
		{timestamp, "2026-12-27 10:20:30", time.Date(2026, 12, 27, 10, 20, 30, 0, madrid)},
		{timestamp, "2026-06-27 10:20:30.123456789", time.Date(2026, 6, 27, 10, 20, 30, 123456789, madrid)},
		{timestamp, "2026-12-27", time.Date(2026, 12, 27, 0, 0, 0, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 UTC", time.Date(2026, 12, 27, 11, 20, 30, 0, madrid)},
		{withZone, "2026-06-27 10:20:30.5 America/New_York", time.Date(2026, 6, 27, 16, 20, 30, 5e8, madrid)},
		{withZone, "2026-12-27 10:20:30.0 +05:30", time.Date(2026, 12, 27, 5, 50, 30, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 Z", time.Date(2026, 12, 27, 11, 20, 30, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 GMT+08:00", time.Date(2026, 12, 27, 3, 20, 30, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 UTC-03:30", time.Date(2026, 12, 27, 14, 50, 30, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 UT+08:00", time.Date(2026, 12, 27, 3, 20, 30, 0, madrid)},
		{withZone, "2026-12-27 10:20:30.0 Etc/GMT-8", time.Date(2026, 12, 27, 3, 20, 30, 0, madrid)},
		{hiveserver.TTypeId_STRING_TYPE, "2026-12-27", "2026-12-27"},
	} {
		hive := textHive(test.columnType, test.text)
		dsn := binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))
		for dsn, expected := range map[string]any{dsn: test.text, dsn + "&parseTime=true&loc=Europe%2FMadrid": test.expected} {
			rows, err := openDB(t, dsn).Query("SELECT a FROM t")
			if err != nil {
				t.Fatal(err)
			}
			columns, err := rows.ColumnTypes()
			if err != nil {
				t.Fatal(err)
			}
			if scanType := columns[0].ScanType(); scanType != reflect.TypeOf(expected) {
				t.Errorf("%s: the type to scan is %v, but the value is a %T", test.columnType, scanType, expected)
			}
			var got any
			if !rows.Next() {
				t.Fatal(rows.Err())
			}
			if err := rows.Scan(&got); err != nil || !reflect.DeepEqual(got, expected) {
				t.Errorf("%s %q: got %v, want %v, error: %v", test.columnType, test.text, got, expected, err)
			}
			rows.Close()
		}
	}
	for expected, hive := range map[string]*fakeHive{
		`can't read the column "a" as a time.Time: parsing time "tomorrow"`:           textHive(date, "tomorrow"),
		`can't read the column "a" as a time.Time: parsing time "2026-12-27 10:2`:     textHive(timestamp, "2026-12-27 10:20"),
		`can't read the column "a" as a time.Time: unknown time zone Mars/Base`:       textHive(withZone, "2026-12-27 10:20:30.0 Mars/Base"),
		`can't read the column "a" as a time.Time: parsing time "2026-12-27 25:20:30`: textHive(withZone, "2026-12-27 25:20:30 Europe/Madrid"),
	} {
		var value time.Time
		db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))+"&parseTime=true")
		expectError(t, db.QueryRow("SELECT a FROM t").Scan(&value), expected)
	}
}

// In some zones there isn't a 00:00 the day that the clock goes forward.
func TestParseDateWithoutMidnight(t *testing.T) {
	for date, zone := range map[string]string{
		"2026-09-06": "America/Santiago",
		"2026-03-08": "America/Havana",
		"2026-03-29": "Asia/Beirut",
		"2018-11-04": "America/Sao_Paulo",
	} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		got, err := parseTime(date, loc)
		if want := date + " 01:00:00"; err != nil || got.Format(time.DateTime) != want {
			t.Errorf("%s in %s: got %v, want %s, error: %v", date, zone, got, want, err)
		}
	}
}

// typeWith returns a type with qualifiers.
func typeWith(columnType hiveserver.TTypeId, qualifiers map[string]int32) *hiveserver.TPrimitiveTypeEntry {
	entry := &hiveserver.TPrimitiveTypeEntry{Type: columnType, TypeQualifiers: hiveserver.NewTTypeQualifiers()}
	entry.TypeQualifiers.Qualifiers = map[string]*hiveserver.TTypeQualifierValue{}
	for name, value := range qualifiers {
		entry.TypeQualifiers.Qualifiers[name] = &hiveserver.TTypeQualifierValue{I32Value: &value}
	}
	return entry
}

func TestColumnSizes(t *testing.T) {
	const unlimited = math.MaxInt64
	types := []struct {
		entry                    *hiveserver.TPrimitiveTypeEntry
		precision, scale, length int64 // -1 if it doesn't have it
	}{
		{typeWith(hiveserver.TTypeId_DECIMAL_TYPE, map[string]int32{"precision": 10, "scale": 2}), 10, 2, -1},
		{typeWith(hiveserver.TTypeId_DECIMAL_TYPE, map[string]int32{"precision": 38, "scale": 0}), 38, 0, -1},
		{typeWith(hiveserver.TTypeId_VARCHAR_TYPE, map[string]int32{"characterMaximumLength": 20}), -1, -1, 20},
		{typeWith(hiveserver.TTypeId_CHAR_TYPE, map[string]int32{"characterMaximumLength": 3}), -1, -1, 3},
		{typeWith(hiveserver.TTypeId_VARCHAR_TYPE, nil), -1, -1, unlimited},
		{&hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_STRING_TYPE}, -1, -1, unlimited},
		{typeWith(hiveserver.TTypeId_STRING_TYPE, map[string]int32{"characterMaximumLength": math.MaxInt32}), -1, -1, unlimited}, // Flink
		{&hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_BINARY_TYPE}, -1, -1, unlimited},
		{&hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_DECIMAL_TYPE}, -1, -1, -1},
		{&hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_INT_TYPE}, -1, -1, -1},
		{nil, -1, -1, -1},
	}
	hive := &fakeHive{onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
		var entries []*hiveserver.TPrimitiveTypeEntry
		for _, column := range types {
			entries = append(entries, column.entry)
		}
		return columnsOf(entries...)
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT * FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	for i, column := range types {
		precision, scale, isDecimal := columns[i].DecimalSize()
		if isDecimal != (column.precision >= 0) || (isDecimal && (precision != column.precision || scale != column.scale)) {
			t.Errorf("column %d: got precision %d and scale %d, %v", i, precision, scale, isDecimal)
		}
		length, hasLength := columns[i].Length()
		if hasLength != (column.length >= 0) || (hasLength && length != column.length) {
			t.Errorf("column %d: got length %d, %v", i, length, hasLength)
		}
	}
}

func TestParseTimeWithNulls(t *testing.T) {
	hive := textHive(hiveserver.TTypeId_TIMESTAMP_TYPE, "")
	onFetch := hive.onFetch
	hive.onFetch = func(call int) *hiveserver.TFetchResultsResp {
		rows := onFetch(call)
		rows.Results.Columns[0].StringVal.Nulls = []byte{1}
		return rows
	}
	value := sql.NullTime{Valid: true}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))+"&parseTime=true")
	if err := db.QueryRow("SELECT a FROM t").Scan(&value); err != nil || value.Valid {
		t.Errorf("got %v, error: %v", value, err)
	}
}

// The columns are only loaded when they are needed, and database/sql always asks for them before the first row.
func TestParseTimeWithoutDatabaseSQL(t *testing.T) {
	hive := textHive(hiveserver.TTypeId_DATE_TYPE, "2026-12-27")
	conn, err := (&Driver{}).Open(binaryDSN(hive.serveBinary(t, "127.0.0.1:0")) + "&parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	next := func(row []driver.Value) error {
		hive.read(func() { hive.fetchCalls = 0 })
		rows, err := conn.(driver.QueryerContext).QueryContext(t.Context(), "SELECT a FROM t", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		return rows.Next(row)
	}
	row := make([]driver.Value, 1)
	if err := next(row); err != nil || row[0] != time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC) {
		t.Errorf("got %v, error: %v", row, err)
	}
	expectError(t, next(make([]driver.Value, 2)), "the number of columns is 1")
	hive.onMetadata = func() *hiveserver.TGetResultSetMetadataResp {
		return &hiveserver.TGetResultSetMetadataResp{Status: errorStatus("no metadata")}
	}
	expectError(t, next(row), "no metadata")
}

func TestTimeParameters(t *testing.T) {
	date := time.Date(2026, 12, 27, 10, 20, 30, 0, time.UTC)
	for options, expected := range map[string]string{
		"": "2026-12-27 10:20:30", "&loc=UTC": "2026-12-27 10:20:30", "&loc=Asia/Kolkata": "2026-12-27 15:50:30",
	} {
		hive := &fakeHive{}
		if _, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))+options).Exec("SELECT ?", date); err != nil {
			t.Fatal(err)
		}
		hive.read(func() {
			if got, want := hive.statements[1], "SELECT  CAST('"+expected+"' AS TIMESTAMP) "; got != want {
				t.Errorf("%s: got %q, want %q", options, got, want)
			}
		})
	}
}

func TestTLSInDSN(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedCert(t)
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	listener := newTrackingListener(t, "127.0.0.1:0")
	hive := &fakeHive{}
	hive.serve(tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{certificate}}))
	for options, expected := range map[string]string{
		"&sslca=" + caFile:                      "",
		"&ssl=true&sslca=" + caFile:             "",
		"&sslinsecureskipverify=true":           "",
		"&ssl=1&sslinsecureskipverify=true":     "",
		"&ssl=true":                             "certificate", // Its CA isn't in the system
		"&ssl=true&sslinsecureskipverify=false": "certificate",
	} {
		err := openDB(t, binaryDSN(listener)+options).Ping()
		if expected != "" {
			expectError(t, err, expected)
		} else if err != nil {
			t.Errorf("%s: %v", options, err)
		}
	}
	for _, options := range []string{"", "&ssl=false"} {
		if openDB(t, binaryDSN(listener)+options).Ping() == nil {
			t.Errorf("%q: it should connect without TLS and fail", options)
		}
	}
	_, err = sql.Open("hive", binaryDSN(listener)+"&sslca=/missing.pem")
	expectError(t, err, "/missing.pem")
}

// The options of the driver aren't sent to the server, and if one is wrong it's an error.
func TestDSNOptions(t *testing.T) {
	options := url.Values{
		"parseTime": {"true"}, "loc": {"Europe/Madrid"},
		"ssl": {"true"}, "sslca": {"/ca.pem"},
		"connectTimeout": {"5s"}, "socketTimeout": {"1m30s"}, "httpTimeout": {"2m"}, "pollInterval": {"50ms"},
		"connectRetries": {"3"}, "connectRetryInterval": {"4s"}, "serverTimeout": {"true"}, "zooKeeperNamespace": {"hive"},
		"hive.exec.parallel": {"true"},
	}
	dsn, err := ParseDSN("hive://host/db?" + options.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !dsn.ParseTime || dsn.Loc.String() != "Europe/Madrid" || !dsn.SSL || dsn.SSLCAFile != "/ca.pem" {
		t.Errorf("got %+v", dsn)
	}
	got := []time.Duration{dsn.ConnectTimeout, dsn.SocketTimeout, dsn.HTTPTimeout, dsn.PollInterval}
	if want := []time.Duration{5 * time.Second, 90 * time.Second, 2 * time.Minute, 50 * time.Millisecond}; !reflect.DeepEqual(got, want) {
		t.Errorf("got the times %v, want %v", got, want)
	}
	if dsn.ConnectRetries != 3 || dsn.ConnectRetryInterval != 4*time.Second || !dsn.ServerTimeout || dsn.Host != "host" || dsn.ZooKeeper != nil {
		t.Errorf("got %+v", dsn)
	}
	if want := map[string]string{"hive.exec.parallel": "true"}; !reflect.DeepEqual(dsn.HiveConfiguration, want) {
		t.Errorf("only the Hive properties should be sent to the server: %v", dsn.HiveConfiguration)
	}
	for _, option := range []string{"ssl=yes", "parseTime=yes", "loc=Mars/Base", "connectTimeout=10", "socketTimeout=0s", "httpTimeout=-1s", "pollInterval=soon",
		"connectRetries=-1", "connectRetries=many", "connectRetryInterval=5", "serverTimeout=10s", "serviceDiscoveryMode=zooKeeperHA"} {
		name, _, _ := strings.Cut(option, "=")
		_, err := sql.Open("hive", "hive://host/db?"+option)
		expectError(t, err, "invalid "+name)
	}
}

// If a wrong TLS option was ignored, the password would be sent in plain text.
func TestWrongTLSOptions(t *testing.T) {
	for option, expected := range map[string]string{
		"ssl=true;sslca=/ca.pem":      "invalid options: invalid semicolon separator in query",
		"ssl=true&sslca=/ca%zz.pem":   `invalid options: invalid URL escape "%zz"`,
		"ssl":                         `invalid ssl ""`,
		"SSL=true":                    `invalid option "SSL": it has to be ssl`,
		"sslCA=/ca.pem":               `invalid option "sslCA": it has to be sslca`,
		"sslInsecureSkipVerify=true":  `invalid option "sslInsecureSkipVerify": it has to be sslinsecureskipverify`,
		"sslinsecureskipverify=never": `invalid sslinsecureskipverify "never"`,
	} {
		_, err := ParseDSN("hive://user:secret@host/db?" + option)
		expectError(t, err, expected)
	}
	for option, skip := range map[string]bool{
		"sslinsecureskipverify=1":     true,
		"sslinsecureskipverify=True":  true,
		"sslinsecureskipverify=false": false,
		"sslinsecureskipverify=":      false,
		"hive.a=50%":                  false, // The ones that aren't about TLS are still ignored
	} {
		dsn, err := ParseDSN("hive://user:secret@host/db?" + option)
		if err != nil || dsn.SSLInsecureSkip != skip {
			t.Errorf("%s: got %+v, error: %v", option, dsn, err)
		}
	}
}

// All the options have to get to the connection, from a DSN and from a Config.
func TestConfiguration(t *testing.T) {
	madrid, err := time.LoadLocation("Europe/Madrid")
	if err != nil {
		t.Fatal(err)
	}
	expected := &connectConfiguration{
		Username: "user", Password: "password", Database: "db", Service: "impala", TransportMode: "http", HTTPPath: "path",
		HiveConfiguration: map[string]string{"a": "b"}, FetchSize: 5, MaxSize: 6, ParseTime: true, Loc: madrid,
		ConnectTimeout: time.Second, SocketTimeout: 2 * time.Second, HttpTimeout: 3 * time.Second, PollIntervalInMillis: 4,
		ServerTimeout: true,
	}
	fromDSN, err := (&Driver{}).OpenConnector("hive://user:password@host/db?transport=http&httpPath=path&service=impala&a=b&fetchSize=5&maxSize=6&" +
		"parseTime=true&loc=Europe/Madrid&connectTimeout=1s&socketTimeout=2s&httpTimeout=3s&pollInterval=4ms&serverTimeout=true")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := fromDSN.(*connector).config.connectConfiguration(); err != nil || !reflect.DeepEqual(got, expected) {
		t.Errorf("from the DSN: got %+v, want %+v, error: %v", got, expected, err)
	}
	defaults := newConnectConfiguration()
	defaults.Service = "hive"
	fastest := *defaults
	fastest.PollIntervalInMillis = 1
	for _, test := range []struct {
		config   Config
		expected *connectConfiguration
	}{
		{Config{
			Username: "user", Password: "password", Database: "db", Service: "impala", TransportMode: "http", HTTPPath: "path",
			HiveConfiguration: map[string]string{"a": "b"}, FetchSize: 5, MaxSize: 6, ParseTime: true, Loc: madrid,
			ConnectTimeout: time.Second, SocketTimeout: 2 * time.Second, HTTPTimeout: 3 * time.Second, PollInterval: 4 * time.Millisecond,
			ServerTimeout: true,
		}, expected},
		{Config{}, defaults},
		{Config{PollInterval: time.Microsecond}, &fastest}, // With 0 it would ask all the time
	} {
		if got, err := test.config.connectConfiguration(); err != nil || !reflect.DeepEqual(got, test.expected) {
			t.Errorf("got %+v, want %+v, error: %v", got, test.expected, err)
		}
	}
}

// The timeouts are for each request, so a statement can take longer.
func TestRequestTimeouts(t *testing.T) {
	for transport, option := range map[string]string{"binary": "&socketTimeout=200ms", "http": "&httpTimeout=200ms"} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			hive := &fakeHive{queryTime: 500 * time.Millisecond}
			db := openDB(t, hive.serveDSN(t, transport)+option+"&pollInterval=10ms")
			for name, run := range map[string]func() error{
				"query": func() error {
					var id int
					return db.QueryRow("SELECT id FROM t").Scan(&id)
				},
				"exec": func() error { _, err := db.Exec("INSERT INTO t VALUES (1)"); return err },
			} {
				hive.read(func() { hive.fetchCalls = 0 })
				start := time.Now()
				if err := run(); err != nil {
					t.Errorf("%s: %v", name, err)
				}
				if elapsed := time.Since(start); elapsed < hive.queryTime {
					t.Errorf("%s: it returned after %v, before the statement finished", name, elapsed)
				}
			}
			hive.read(func() {
				if hive.asyncCalls != len(hive.statements) || hive.openOperations != 0 {
					t.Errorf("%d of %d statements were asynchronous, %d are open", hive.asyncCalls, len(hive.statements), hive.openOperations)
				}
				hive.compileTime = time.Second
			})
			if _, err := db.Query("SELECT id FROM t"); err == nil {
				t.Error("a request that takes a second should fail")
			}
			hive.read(func() { hive.compileTime, hive.fetchCalls = 0, 0 })
			if err := db.Ping(); err != nil {
				t.Errorf("the next request should work: %v", err)
			}
		})
	}
}

func TestConnectTimeouts(t *testing.T) {
	neverReplies := newTrackingListener(t, "127.0.0.1:0") // The system accepts the connection, but nobody reads it
	hangs := func(ctx context.Context, network, address string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	for _, transport := range []string{"binary", "http"} {
		for name, config := range map[string]Config{
			"dialer": {DialContext: hangs},
			"TLS":    {SSLInsecureSkip: true},
		} {
			t.Run(transport+" "+name, func(t *testing.T) {
				config.Host, config.Port, config.TransportMode = "127.0.0.1", neverReplies.port(), transport
				config.ConnectTimeout = 100 * time.Millisecond
				db := OpenDB(config)
				defer db.Close()
				within(t, 3*time.Second, func() {
					if err := db.Ping(); err == nil {
						t.Error("expected an error, the server doesn't reply")
					}
				})
			})
		}
	}
}

func TestDialContext(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			hive := &fakeHive{}
			var listener *trackingListener
			if transport == "http" {
				listener = hive.serveHTTP(t, nil)
			} else {
				listener = hive.serveBinary(t, "127.0.0.1:0")
			}
			var dialed atomic.Value
			db := OpenDB(Config{
				Host: "hive.internal", Port: 10000, Auth: "NOSASL", TransportMode: transport,
				DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
					dialed.Store(network + " " + address)
					conn, err := (&net.Dialer{}).DialContext(ctx, network, listener.Addr().String())
					return struct{ net.Conn }{conn}, err // Like the ones of a tunnel, it isn't a net.TCPConn
				},
			})
			defer db.Close()
			for range 2 { // The second one reuses the connection
				if err := db.Ping(); err != nil {
					t.Fatal(err)
				}
			}
			if accepted, _ := listener.counts(); dialed.Load() != "tcp hive.internal:10000" || accepted != 1 {
				t.Errorf("it connected to %v, %d times", dialed.Load(), accepted)
			}
		})
	}
}

func TestPollInterval(t *testing.T) {
	const calls = 100 // With the default it would take 20 seconds
	hive := &fakeHive{onStatus: func(call int) *hiveserver.TGetOperationStatusResp {
		if call < calls {
			return operationInState(hiveserver.TOperationState_RUNNING_STATE)
		}
		return operationInState(hiveserver.TOperationState_FINISHED_STATE)
	}}
	db := OpenDB(Config{Host: "127.0.0.1", Port: hive.serveBinary(t, "127.0.0.1:0").port(), Auth: "NOSASL", PollInterval: time.Millisecond})
	defer db.Close()
	within(t, 10*time.Second, func() {
		if _, err := db.ExecContext(t.Context(), "INSERT INTO t VALUES (1)"); err != nil {
			t.Error(err)
		}
	})
}

// A long interval can't delay the end of the context.
func TestContextEndsBetweenPolls(t *testing.T) {
	for name, hive := range map[string]*fakeHive{
		"while it runs": {onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			return operationInState(hiveserver.TOperationState_RUNNING_STATE)
		}},
		"while it fetches": {onFetch: func(int) *hiveserver.TFetchResultsResp { return stillExecuting() }},
		"without rows yet": {onFetch: func(int) *hiveserver.TFetchResultsResp { return intRows(true) }},
	} {
		t.Run(name, func(t *testing.T) {
			db := OpenDB(Config{Host: "127.0.0.1", Port: hive.serveBinary(t, "127.0.0.1:0").port(), Auth: "NOSASL", PollInterval: time.Hour})
			defer db.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			within(t, 3*time.Second, func() {
				var id int
				if err := db.QueryRowContext(ctx, "SELECT id FROM t").Scan(&id); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
				}
			})
		})
	}
}

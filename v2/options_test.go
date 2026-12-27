package gohive

import (
	"database/sql"
	"database/sql/driver"
	"math"
	"net/url"
	"reflect"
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

// The options of the driver aren't sent to the server, and if one is wrong it's an error.
func TestDSNOptions(t *testing.T) {
	options := url.Values{"parseTime": {"true"}, "loc": {"Europe/Madrid"}, "hive.exec.parallel": {"true"}}
	dsn, err := ParseDSN("hive://host/db?" + options.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !dsn.ParseTime || dsn.Loc.String() != "Europe/Madrid" {
		t.Errorf("got %+v", dsn)
	}
	if want := map[string]string{"hive.exec.parallel": "true"}; !reflect.DeepEqual(dsn.HiveConfiguration, want) {
		t.Errorf("only the Hive properties should be sent to the server: %v", dsn.HiveConfiguration)
	}
	for _, option := range []string{"parseTime=yes", "loc=Mars/Base"} {
		_, err := sql.Open("hive", "hive://host/db?"+option)
		expectError(t, err, "invalid "+option[:3])
	}
}

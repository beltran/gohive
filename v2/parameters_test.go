package gohive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/beltran/gohive/v2/hiveserver"
)

func TestSplitParameters(t *testing.T) {
	for statement, expected := range map[string][]string{
		"":                      {""},
		"SELECT 1":              {"SELECT 1"},
		"?":                     {"", ""},
		"a = ? AND b IN (?,?)":  {"a = ", " AND b IN (", ",", ")"},
		"SELECT 'año', ?, 'ñ'":  {"SELECT 'año', ", ", 'ñ'"},
		"5-?/?*?":               {"5-", "/", "*", ""},
		"SELECT ${env:HOME}, ?": {"SELECT ${env:HOME}, ", ""},

		// Strings
		`'?', ?`:           {`'?', `, ``},
		`"?", ?`:           {`"?", `, ``},
		`'it''s ?', ?`:     {`'it''s ?', `, ``},
		`'it\'s ?', ?`:     {`'it\'s ?', `, ``},
		`"a \" ? ' ", ?`:   {`"a \" ? ' ", `, ``},
		`'a " ? -- /*', ?`: {`'a " ? -- /*', `, ``},
		`'\\', ?, '\\'`:    {`'\\', `, `, '\\'`},
		"'a\n?\\\n', ?":    {"'a\n?\\\n', ", ""},
		`'', ?`:            {`'', `, ``},

		// Strings of Spark, where \ isn't an escape
		`r'\d?', ?, R"?\d", ?`: {`r'\d?', `, `, R"?\d", `, ``},
		`bar'\'?', ?`:          {`bar'\'?', `, ``},
		`ñr'\'?', _r'\'?', ?`:  {`ñr'\'?', _r'\'?', `, ``},
		`1r'\'?', ?`:           {`1r'\'?', `, ``},
		`'r'\?, ?`:             {`'r'\`, `, `, ``},
		`r'\\', ?, '\'?'`:      {`r'\\', `, `, '\'?'`},
		`rank ? r ?`:           {`rank `, ` r `, ``},
		`$1 ? $`:               {`$1 `, ` $`},

		// Names
		"`a?`, ?":         {"`a?`, ", ""},
		"`a``?'`, ?, `'`": {"`a``?'`, ", ", `'`"},
		"`(a|b)?+.+`, ?":  {"`(a|b)?+.+`, ", ""},

		// Comments
		"1 -- it's ?\n, ?":       {"1 -- it's ?\n, ", ""},
		"1 -- it's ?\r, ?":       {"1 -- it's ?\r, ", ""},
		"? -- ?":                 {"", " -- ?"},
		"1 /* it's -- ? \n*/, ?": {"1 /* it's -- ? \n*/, ", ""},
		"/**/?/***/?/*/ */?":     {"/**/", "/***/", "/*/ */", ""},
		"/*+ MAPJOIN(a) ? */ ?":  {"/*+ MAPJOIN(a) ? */ ", ""},
		"/ * ? * /":              {"/ * ", " * /"},
		"- - ? '--' ?":           {"- - ", " '--' ", ""},
	} {
		if parts, err := splitParameters(statement); err != nil || !reflect.DeepEqual(parts, expected) {
			t.Errorf("%q: got %q, want %q, error: %v", statement, parts, expected, err)
		}
	}
	for statement, expected := range map[string]string{
		"SELECT 'a, ?":           `doesn't end: "'a, ?"`,
		`SELECT 'a\', ?`:         `doesn't end: "'a\\', ?"`,
		`SELECT "a', ?`:          `doesn't end: "\"a', ?"`,
		"SELECT `a, ?":           "doesn't end: \"`a, ?\"",
		"SELECT /* a, ?":         `doesn't end: "/* a, ?"`,
		"SELECT /*/ ?":           `doesn't end: "/*/ ?"`,
		"SELECT r'a, ?":          `doesn't end: "'a, ?"`,
		"/* a /* b */ ? */":      `not all the servers agree on where this ends: "/* a /* b */ ? */"`,
		"/* a /*/ ? */":          `not all the servers agree on where this ends: "/* a /*/ ? */"`,
		"/*/*/ ? */":             `not all the servers agree on where this ends: "/*/*/ ? */"`,
		"SELECT 1 -- C:\\\n, ?":  `not all the servers agree on where this ends: "-- C:\\\n, ?"`,
		"SELECT `a\\`, ?, `b\\`": "not all the servers agree on where this ends: \"`a\\\\`, ?, `b\\\\`\"",
		`SELECT r'\', ?, r'\'`:   `not all the servers agree on where this ends: "r'\\', ?, r'\\'"`,
		`SELECT R"\", ?, R"\"`:   `not all the servers agree on where this ends: "R\"\\\", ?, R\"\\\""`,
		"SELECT $$a$$, ?":        `not all the servers agree on where this ends: "$$a$$, ?"`,
		"SELECT x$ñ$, ?, y$ñ$":   `not all the servers agree on where this ends: "$ñ$, ?, y$ñ$"`,
	} {
		_, err := splitParameters(statement)
		expectError(t, err, expected)
	}
}

func TestParameterValues(t *testing.T) {
	date := time.Date(2026, 12, 27, 10, 20, 30, 123456789, time.FixedZone("", 3600))
	for _, test := range []struct {
		value    driver.Value
		expected string
	}{
		{nil, "NULL"},
		{true, "TRUE"},
		{false, "FALSE"},
		{int64(0), "0"},
		{int64(-1), "(-1)"},
		{int64(math.MaxInt64), "9223372036854775807"},
		{int64(math.MinInt64 + 1), "(-9223372036854775807)"},
		{int64(math.MinInt64), "CAST('-9223372036854775808' AS BIGINT)"},
		{0.1, "CAST(1E-01 AS DOUBLE)"},
		{-1.5, "CAST(-1.5E+00 AS DOUBLE)"},
		{math.Copysign(0, -1), "CAST(-0E+00 AS DOUBLE)"},
		{math.MaxFloat64, "CAST(1.7976931348623157E+308 AS DOUBLE)"},
		{math.NaN(), "CAST('NaN' AS DOUBLE)"},
		{math.Inf(1), "CAST('Infinity' AS DOUBLE)"},
		{math.Inf(-1), "CAST('-Infinity' AS DOUBLE)"},
		{"", "''"},
		{`año "?" ;--`, `'año "?" ;--'`},
		{`it's \ ${env:PATH}`, `'it\u0027s \u005c \u0024{env:PATH}'`},
		{`\`, `'\u005c'`},
		{"1\r\n2/**/**/", `'1\r\n2/**\u002f**\u002f'`},
		{[]byte(nil), "NULL"},
		{[]byte{}, "unhex('')"},
		{[]byte("\x00\xff'"), "unhex('00ff27')"},
		{date, "CAST('2026-12-27 09:20:30.123456789' AS TIMESTAMP)"},
		{time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), "CAST('0001-01-01 00:00:00' AS TIMESTAMP)"},
	} {
		if got, err := literal(test.value, time.UTC); err != nil || got != test.expected {
			t.Errorf("%#v: got %s, want %s, error: %v", test.value, got, test.expected, err)
		}
	}
	for expected, value := range map[string]driver.Value{
		"isn't valid UTF-8": "\xff",
		"has a NUL":         "a\x00",
		"the year 0":        time.Date(1, 1, 1, 0, 0, 0, 0, time.FixedZone("", 1)),
		"the year 10000":    time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		"the type int":      1,
	} {
		_, err := literal(value, time.UTC)
		expectError(t, err, expected)
	}
}

// openWithoutDatabase connects without sending any statement, to select the database.
func (f *fakeHive) openWithoutDatabase(t *testing.T) *sql.DB {
	t.Helper()
	db := OpenDB(Config{Host: "127.0.0.1", Port: f.serveBinary(t, "127.0.0.1:0").port(), Auth: "NOSASL"})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func TestParameters(t *testing.T) {
	hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp { return intRows(false, 1) }}
	db := hive.openWithoutDatabase(t)
	type named string
	arguments := []any{5, named("it's"), sql.NullString{}}
	const statement = "SELECT * FROM t WHERE a =? AND b = ? OR c = ? -- ?"
	const expected = "SELECT * FROM t WHERE a = 5  AND b =  'it\\u0027s'  OR c =  NULL  -- ?"
	var id int
	if err := db.QueryRow(statement, arguments...).Scan(&id); err != nil || id != 1 {
		t.Errorf("got %d, error: %v", id, err)
	}
	if _, err := db.ExecContext(t.Context(), statement, arguments...); err != nil {
		t.Error(err)
	}
	prepared, err := db.Prepare(statement)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.QueryRow(arguments...).Scan(&id); err != nil {
		t.Error(err)
	}
	if _, err := prepared.ExecContext(t.Context(), arguments...); err != nil {
		t.Error(err)
	}
	if err := prepared.Close(); err != nil {
		t.Error(err)
	}
	hive.read(func() {
		if want := []string{expected, expected, expected, expected}; !reflect.DeepEqual(hive.statements, want) || hive.openOperations != 0 {
			t.Errorf("got %q, want %q, with %d operations open", hive.statements, want, hive.openOperations)
		}
	})
}

// Without parameters what's sent can't change, not even if the driver doesn't understand it.
func TestStatementWithoutParameters(t *testing.T) {
	hive := &fakeHive{}
	db := hive.openWithoutDatabase(t)
	const statement = "SELECT ?, 'it\\'s' /* a /* b */ */, 'c"
	if _, err := db.Exec(statement); err != nil {
		t.Error(err)
	}
	prepared, err := db.Prepare(statement)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if _, err := prepared.Exec(); err != nil {
		t.Error(err)
	}
	_, err = prepared.Exec(1)
	expectError(t, err, "not all the servers agree on where this ends")
	hive.read(func() {
		if want := []string{statement, statement}; !reflect.DeepEqual(hive.statements, want) {
			t.Errorf("got %q, want %q", hive.statements, want)
		}
	})
}

func TestWrongParameters(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	db := hive.openWithoutDatabase(t)
	prepared, err := db.Prepare("SELECT ?")
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	for expected, run := range map[string]func() error{
		"has 1 parameters, but got 2 values": func() error { _, err := db.Exec("INSERT INTO t VALUES (?)", 1, 2); return err },
		"has 2 parameters, but got 1 values": func() error { _, err := db.Query("SELECT ?, ?", 1); return err },
		"has 0 parameters, but got 1 values": func() error { _, err := db.Query("SELECT '?'", 1); return err },
		"expected 1 arguments, got 0":        func() error { _, err := prepared.Query(); return err },
		"expected 1 arguments, got 2":        func() error { _, err := prepared.Exec(1, 2); return err },
		`can't have a name, like "id"`:       func() error { _, err := db.Query("SELECT ?", sql.Named("id", 1)); return err },
		"parameter 2: the string":            func() error { _, err := db.Query("SELECT ?, ?", 1, "\xff"); return err },
		"unsupported type []int":             func() error { _, err := db.Query("SELECT ?", []int{1}); return err },
	} {
		expectError(t, run(), expected)
	}
	hive.read(func() {
		if len(hive.statements) != 0 {
			t.Errorf("nothing should be sent to the server, it got %q", hive.statements)
		}
	})
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Errorf("the connection can still be used: %v", err)
	}
}

// Whatever the statement is, its parts can't be changed and the values can't be read as something else.
func FuzzParameters(f *testing.F) {
	for _, statement := range []string{"SELECT ?", "'?' ?", "`a``b` ? \"\\\"\"", "r'\\' ? -- ?\n?", "/* ? */ ? $a$ ' $a$ - ?", "a = '\\\\' ?"} {
		for _, value := range []string{"", "'", `\`, `\'`, "*/ -- /* \n", "${env:PATH} $$ ?", "año \x00 \\u0027 \\047"} {
			f.Add(statement, value)
		}
	}
	f.Fuzz(func(t *testing.T, statement, value string) {
		parts, err := splitParameters(statement)
		if err != nil {
			return
		}
		if joined := strings.Join(parts, "?"); joined != statement {
			t.Fatalf("got %q, want %q", joined, statement)
		}
		for _, value := range []driver.Value{value, []byte(value), int64(-1)} {
			text, err := literal(value, time.UTC)
			if err != nil {
				continue
			}
			if value, ok := value.(string); ok {
				inside := text[1 : len(text)-1]
				if strings.ContainsAny(inside, "'$\n\r") || strings.Contains(inside, "*/") || strings.HasSuffix(inside, `\`) {
					t.Fatalf("%q can end something: %s", value, text)
				}
				if read := unescapeSQLString(text); read != value {
					t.Fatalf("the server would read %q, want %q", read, value)
				}
			}
			if len(parts) == 1 {
				continue
			}
			args := make([]driver.NamedValue, len(parts)-1)
			for i := range args {
				args[i].Value = value
			}
			result, err := interpolate(statement, args, time.UTC)
			if err != nil {
				t.Fatal(err)
			}
			if rest, err := splitParameters(result); err != nil || len(rest) != 1 {
				t.Fatalf("the values of %q changed how it's read: %q, error: %v", statement, result, err)
			}
		}
	})
}

// unescapeSQLString returns the value of a string in a statement. It's like the function with this name in Hive
// (BaseSemanticAnalyzer.java), that Impala and Flink also use. Spark has a copy.
func unescapeSQLString(literal string) string {
	text := utf16.Encode([]rune(literal))
	var value []uint16
	for i := 1; i < len(text)-1; i++ {
		if text[i] != '\\' {
			value = append(value, text[i])
			continue
		}
		if text[i+1] == 'u' && i+6 < len(text) {
			if code, err := strconv.ParseUint(string(utf16.Decode(text[i+2:i+6])), 16, 16); err == nil {
				value = append(value, uint16(code))
				i += 5
				continue
			}
		}
		i++
		switch text[i] {
		case 'n':
			value = append(value, '\n')
		case 'r':
			value = append(value, '\r')
		default:
			// The driver doesn't write any other
			value = append(value, []uint16{'<', text[i], '>'}...)
		}
	}
	return string(utf16.Decode(value))
}

// Other packages can wrap the driver, and call its methods directly.
func TestPreparedStatementWithoutDatabaseSQL(t *testing.T) {
	hive := &fakeHive{}
	conn, err := openDB(t, "hive://127.0.0.1/default").Driver().Open(binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for statement, expected := range map[string]int{"SELECT 1": 0, "SELECT ?, '?', ?": 2, "SELECT 'a, ?": -1} {
		prepared, err := conn.(driver.ConnPrepareContext).PrepareContext(context.Background(), statement)
		if err != nil {
			t.Fatal(err)
		}
		if number := prepared.NumInput(); number != expected {
			t.Errorf("%s: got %d parameters, want %d", statement, number, expected)
		}
		prepared.Close()
	}
	prepared, err := conn.Prepare("SELECT ?")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := prepared.Query([]driver.Value{int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if _, err := prepared.Exec([]driver.Value{"a"}); err != nil {
		t.Error(err)
	}
	hive.read(func() {
		if want := []string{"USE `default`", "SELECT  1 ", "SELECT  'a' "}; !reflect.DeepEqual(hive.statements, want) {
			t.Errorf("got %q, want %q", hive.statements, want)
		}
	})
}

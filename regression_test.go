package gohive

// These tests don't need any external service, they can be run with:
//   METASTORE_SKIP=1 go test .

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/md5"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hiveserver"
)

var background = context.Background()

func expectError(t *testing.T, err error, expected ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("expected an error with %q", expected)
		return
	}
	for _, text := range expected {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("%q is missing in the error: %v", text, err)
		}
	}
}

func expectClosedSockets(t *testing.T, listener *trackingListener) {
	t.Helper()
	eventually(t, "all the sockets to be closed", func() bool {
		_, open := listener.counts()
		return open == 0
	})
}

// --- Rows and errors that were lost ---

// This is the loop in the README. The rows of the batch that failed can't be recovered, so
// the loop has to stop with an error.
func TestFetchErrorIsNotLost(t *testing.T) {
	var id int32
	for name, next := range map[string]func(*Cursor){
		"FetchOne": func(cursor *Cursor) { cursor.FetchOne(background, &id) },
		"RowMap":   func(cursor *Cursor) { cursor.RowMap(background) },
	} {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
				switch call {
				case 1:
					return intRows(false, 1)
				case 2:
					return fetchError("lost a block")
				case 3:
					return intRows(false, 3)
				}
				return intRows(false)
			}}
			cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
			rows := 0
			for cursor.HasMore(background) {
				next(cursor)
				if cursor.Err != nil {
					break
				}
				rows++
			}
			expectError(t, cursor.Err, "lost a block")
			if rows != 1 {
				t.Errorf("expected to read 1 row before the error, got %d", rows)
			}

			// Asking again is still possible, it's a way of waiting for an async statement
			if !cursor.HasMore(background) || cursor.Err != nil {
				t.Errorf("HasMore should have fetched the next rows, error: %v", cursor.Err)
			}
			if next(cursor); cursor.Err != nil {
				t.Error(cursor.Err)
			}
		})
	}
}

// Hive closes the connection if it gets a request without an operation
func TestCallsWithoutOperation(t *testing.T) {
	calls := map[string]func(*Cursor){
		"Poll":              func(cursor *Cursor) { cursor.Poll(true) },
		"Finished":          func(cursor *Cursor) { cursor.Finished() },
		"WaitForCompletion": func(cursor *Cursor) { cursor.WaitForCompletion(background) },
		"Cancel":            func(cursor *Cursor) { cursor.Cancel() },
		"FetchLogs":         func(cursor *Cursor) { cursor.FetchLogs() },
		"Description":       func(cursor *Cursor) { cursor.Description() },
		"FetchOne":          func(cursor *Cursor) { cursor.FetchOne(background) },
		"RowMap":            func(cursor *Cursor) { cursor.RowMap(background) },
		"HasMore": func(cursor *Cursor) {
			if !cursor.HasMore(background) {
				t.Error("HasMore should return true if there's an error, so the loop finds it")
			}
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
				if statement == "SELECT wrong" {
					resp.Status, resp.OperationHandle = fullErrorStatus("no such column", "42000", 10004), nil
				}
			}}
			cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
			call(cursor)
			expectError(t, cursor.Err)

			cursor.Exec(background, "SELECT wrong")
			expectError(t, cursor.Err, "no such column")
			call(cursor)
			expectError(t, cursor.Err, "no such column")

			cursor.Exec(background, "SELECT id FROM t")
			if cursor.Err != nil {
				t.Errorf("the connection doesn't work anymore: %v", cursor.Err)
			}
		})
	}
}

func TestStatementWithoutResultSet(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet, onFetch: func(int) *hiveserver.TFetchResultsResp {
		return fetchError("The query did not generate a result set!")
	}}
	cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "CREATE TABLE t (id INT)")
	if cursor.HasMore(background) || cursor.Err != nil {
		t.Errorf("there are no rows to read, error: %v", cursor.Err)
	}
	cursor.FetchOne(background)
	expectError(t, cursor.Err, "No more rows are left")
}

// With hive.server2.async.exec.async.compile=true Hive doesn't know if there's a result set
// until the statement is compiled, which is after replying to the request to execute it.
func TestResultSetIsKnownAfterExecuting(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet, onStatus: func(call int) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(hiveserver.TOperationState_FINISHED_STATE)
		hasResultSet := true
		resp.HasResultSet = &hasResultSet
		return resp
	}}
	cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
	cursor.Execute(background, "SELECT id FROM t", true)
	cursor.WaitForCompletion(background)
	if cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
	var id int32
	cursor.FetchOne(background, &id)
	if cursor.Err != nil || id != 1 {
		t.Errorf("expected the first row, got %d, error: %v", id, cursor.Err)
	}
}

// The same, but the program asks for the rows without waiting for the statement
func TestResultSetIsNotKnownYet(t *testing.T) {
	withResultSet := func(state hiveserver.TOperationState, hasResultSet bool) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(state)
		resp.HasResultSet = &hasResultSet
		return resp
	}
	// The third time that the driver asks for the status the reply is the last one
	execute := func(t *testing.T, last *hiveserver.TGetOperationStatusResp) (*fakeHive, *Cursor) {
		hive := &fakeHive{onExecute: noResultSet, onStatus: func(call int) *hiveserver.TGetOperationStatusResp {
			if call < 3 {
				return withResultSet(hiveserver.TOperationState_RUNNING_STATE, false)
			}
			return last
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Execute(background, "SELECT id FROM t", true)
		if cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		return hive, cursor
	}

	t.Run("it returns rows", func(t *testing.T) {
		_, cursor := execute(t, withResultSet(hiveserver.TOperationState_FINISHED_STATE, true))
		var ids []int32
		for cursor.HasMore(background) && cursor.Err == nil {
			var id int32
			cursor.FetchOne(background, &id)
			ids = append(ids, id)
		}
		if cursor.Err != nil || !reflect.DeepEqual(ids, []int32{1, 2}) {
			t.Errorf("expected 2 rows, got %v, error: %v", ids, cursor.Err)
		}
	})
	t.Run("it doesn't return rows", func(t *testing.T) {
		hive, cursor := execute(t, withResultSet(hiveserver.TOperationState_FINISHED_STATE, false))
		for i := 0; i < 2; i++ {
			if cursor.HasMore(background) || cursor.Err != nil {
				t.Errorf("there are no rows to read, error: %v", cursor.Err)
			}
		}
		hive.read(func() {
			if hive.statusCalls != 3 || hive.fetchCalls != 0 {
				t.Errorf("once it finishes there's nothing to ask, status=%d fetch=%d", hive.statusCalls, hive.fetchCalls)
			}
		})
	})
	t.Run("it fails", func(t *testing.T) {
		message := "Table not found"
		failed := withResultSet(hiveserver.TOperationState_ERROR_STATE, false)
		failed.ErrorMessage = &message
		_, cursor := execute(t, failed)
		if !cursor.HasMore(background) {
			t.Error("HasMore should return true if there's an error")
		}
		expectError(t, cursor.Err, message)
		cursor.FetchOne(background)
		expectError(t, cursor.Err, message)
	})
	t.Run("the context ends", func(t *testing.T) {
		hive, cursor := execute(t, withResultSet(hiveserver.TOperationState_RUNNING_STATE, false))
		ctx, cancel := context.WithTimeout(background, 50*time.Millisecond)
		defer cancel()
		within(t, 3*time.Second, func() {
			if !cursor.HasMore(ctx) || !errors.Is(cursor.Err, context.DeadlineExceeded) {
				t.Errorf("expected the error of the context, got: %v", cursor.Err)
			}
		})
		if cursor.FetchOne(ctx); !errors.Is(cursor.Err, context.DeadlineExceeded) {
			t.Errorf("expected the error of the context, got: %v", cursor.Err)
		}
		hive.read(func() {
			hive.onStatus = func(int) *hiveserver.TGetOperationStatusResp {
				return withResultSet(hiveserver.TOperationState_FINISHED_STATE, true)
			}
		})
		var id int32
		if cursor.FetchOne(background, &id); cursor.Err != nil || id != 1 {
			t.Errorf("the rows can still be read with another context, got %d, error: %v", id, cursor.Err)
		}
	})
}

func TestEmptyBatchIsNotTheEnd(t *testing.T) {
	hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
		switch call {
		case 1, 3:
			return intRows(true)
		case 2:
			return intRows(true, 1, 2)
		case 4:
			return intRows(true, 3)
		}
		return intRows(false)
	}}
	cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
	count := 0
	for cursor.HasMore(background) && cursor.Err == nil {
		cursor.RowMap(background)
		count++
	}
	if cursor.Err != nil || count != 3 {
		t.Errorf("expected 3 rows, got %d, error: %v", count, cursor.Err)
	}
}

// Impala replies like this, without results, if there aren't rows after FETCH_ROWS_TIMEOUT_MS. That's 10 seconds
// by default, so it happens when fetching from an async statement that takes longer.
func stillExecuting() *hiveserver.TFetchResultsResp {
	hasMore := true
	status := &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_STILL_EXECUTING_STATUS}
	return &hiveserver.TFetchResultsResp{Status: status, HasMoreRows: &hasMore}
}

func TestFetchWhileStillExecuting(t *testing.T) {
	t.Run("until there are rows", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
			switch call {
			case 1, 2, 4:
				return stillExecuting()
			case 3:
				return intRows(true, 1, 2)
			case 5:
				return intRows(true, 3)
			}
			return intRows(false)
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Execute(background, "SELECT id FROM t", true)
		var ids []int32
		for cursor.HasMore(background) && cursor.Err == nil {
			var id int32
			cursor.FetchOne(background, &id)
			ids = append(ids, id)
		}
		if cursor.Err != nil || !reflect.DeepEqual(ids, []int32{1, 2, 3}) {
			t.Errorf("expected 3 rows, got %v, error: %v", ids, cursor.Err)
		}
	})
	t.Run("until the context ends", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp { return stillExecuting() }}
		cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Execute(background, "SELECT id FROM t", true)
		ctx, cancel := context.WithTimeout(background, 50*time.Millisecond)
		defer cancel()
		within(t, 3*time.Second, func() { cursor.FetchOne(ctx) })
		if !errors.Is(cursor.Err, context.DeadlineExceeded) {
			t.Errorf("expected the error of the context, got: %v", cursor.Err)
		}
	})
}

// Spark says that all the statements have a result set. The one of a CREATE TABLE doesn't have any columns.
func TestResultSetWithoutColumns(t *testing.T) {
	execute := func(t *testing.T, results *hiveserver.TRowSet) *Cursor {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus(), Results: results}
		}}
		return hive.serveBinary(t, "127.0.0.1:0").execute(t, "CREATE TABLE t (id INT)")
	}
	t.Run("empty", func(t *testing.T) {
		cursor := execute(t, &hiveserver.TRowSet{Rows: []*hiveserver.TRow{}, Columns: []*hiveserver.TColumn{}})
		if cursor.HasMore(background) || cursor.Err != nil {
			t.Errorf("a statement that doesn't return anything isn't an error: %v", cursor.Err)
		}
	})
	// Only the format with columns is supported, the rows of the other one can't be lost without an error
	t.Run("with rows", func(t *testing.T) {
		cursor := execute(t, &hiveserver.TRowSet{Rows: []*hiveserver.TRow{{ColVals: []*hiveserver.TColumnValue{}}}})
		cursor.HasMore(background)
		expectError(t, cursor.Err)
	})
}

// ConnectConfiguration can be created without NewConnectConfiguration
func TestDefaultsOfConfiguration(t *testing.T) {
	for name, configuration := range map[string]*ConnectConfiguration{
		"nil":           nil,
		"empty":         {},
		"no fetch size": {TransportMode: "binary"},
	} {
		for _, listener := range []*trackingListener{(&fakeHive{}).serveBinary(t, "127.0.0.1:0"), serveSASL(t, (&fakeHive{}).replySASL)} {
			t.Run(name+" "+listener.auth, func(t *testing.T) {
				cursor := listener.connect(t, configuration).Cursor()
				cursor.Exec(background, "SELECT id FROM t")
				if !cursor.HasMore(background) || cursor.Err != nil {
					t.Errorf("the rows weren't fetched, error: %v", cursor.Err)
				}
			})
		}
	}
}

func TestRowMapHasAllTheColumns(t *testing.T) {
	text := func(value string) *hiveserver.TColumn {
		return &hiveserver.TColumn{StringVal: &hiveserver.TStringColumn{Values: []string{value}, Nulls: []byte{0}}}
	}
	columns := []struct {
		kind  hiveserver.TTypeId
		value *hiveserver.TColumn
	}{
		{hiveserver.TTypeId_INT_TYPE, &hiveserver.TColumn{I32Val: &hiveserver.TI32Column{Values: []int32{7}, Nulls: []byte{0}}}},
		{hiveserver.TTypeId_NULL_TYPE, &hiveserver.TColumn{StringVal: &hiveserver.TStringColumn{Values: []string{""}, Nulls: []byte{1}}}},
		{hiveserver.TTypeId_INTERVAL_DAY_TIME_TYPE, text("1 00:00:00")},
		{hiveserver.TTypeId_INTERVAL_YEAR_MONTH_TYPE, text("1-2")},
		{hiveserver.TTypeId_TIMESTAMPLOCALTZ_TYPE, text("2020-01-01 00:00:00.0 UTC")},
		{hiveserver.TTypeId_USER_DEFINED_TYPE, text("custom")},
	}
	schema, rowSet := &hiveserver.TTableSchema{}, &hiveserver.TRowSet{Rows: []*hiveserver.TRow{}}
	for i, column := range columns {
		schema.Columns = append(schema.Columns, &hiveserver.TColumnDesc{
			ColumnName: fmt.Sprintf("c%d", i),
			TypeDesc: &hiveserver.TTypeDesc{Types: []*hiveserver.TTypeEntry{{
				PrimitiveEntry: &hiveserver.TPrimitiveTypeEntry{Type: column.kind},
			}}},
		})
		rowSet.Columns = append(rowSet.Columns, column.value)
	}
	hive := &fakeHive{
		onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
			return &hiveserver.TGetResultSetMetadataResp{Status: okStatus(), Schema: schema}
		},
		onFetch: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus(), Results: rowSet}
		},
	}
	cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT * FROM t")
	expected := map[string]interface{}{
		"c0": int32(7), "c1": nil, "c2": "1 00:00:00", "c3": "1-2", "c4": "2020-01-01 00:00:00.0 UTC", "c5": "custom",
	}
	if row := cursor.RowMap(background); cursor.Err != nil || !reflect.DeepEqual(row, expected) {
		t.Errorf("expected %v, got %v, error: %v", expected, row, cursor.Err)
	}
}

// The rows start with each of the types, because the first column is also used to know how many rows there are.
func TestTypesAndNulls(t *testing.T) {
	nulls := []byte{2} // The second row
	for name, tc := range map[string]struct {
		column   *hiveserver.TColumn
		expected interface{}
	}{
		"binary":   {&hiveserver.TColumn{BinaryVal: &hiveserver.TBinaryColumn{Values: [][]byte{[]byte("ab"), {}}, Nulls: nulls}}, []byte("ab")},
		"tinyint":  {&hiveserver.TColumn{ByteVal: &hiveserver.TByteColumn{Values: []int8{-8, 0}, Nulls: nulls}}, int8(-8)},
		"smallint": {&hiveserver.TColumn{I16Val: &hiveserver.TI16Column{Values: []int16{-16, 0}, Nulls: nulls}}, int16(-16)},
		"int":      {&hiveserver.TColumn{I32Val: &hiveserver.TI32Column{Values: []int32{-32, 0}, Nulls: nulls}}, int32(-32)},
		"bigint":   {&hiveserver.TColumn{I64Val: &hiveserver.TI64Column{Values: []int64{-64, 0}, Nulls: nulls}}, int64(-64)},
		"double":   {&hiveserver.TColumn{DoubleVal: &hiveserver.TDoubleColumn{Values: []float64{0.5, 0}, Nulls: nulls}}, 0.5},
		"boolean":  {&hiveserver.TColumn{BoolVal: &hiveserver.TBoolColumn{Values: []bool{true, false}, Nulls: nulls}}, true},
		"string":   {&hiveserver.TColumn{StringVal: &hiveserver.TStringColumn{Values: []string{"ab", ""}, Nulls: nulls}}, "ab"},
	} {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
				return &hiveserver.TFetchResultsResp{Status: okStatus(), Results: &hiveserver.TRowSet{
					Rows: []*hiveserver.TRow{}, Columns: []*hiveserver.TColumn{tc.column},
				}}
			}}
			cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
			for row, expected := range []interface{}{tc.expected, nil} {
				if got := cursor.RowMap(background); cursor.Err != nil || !reflect.DeepEqual(got, map[string]interface{}{"id": expected}) {
					t.Errorf("RowMap, row %d: got %v, want %v, error: %v", row, got, expected, cursor.Err)
				}
			}
			// A pointer to a pointer is nil if the value is NULL. For the binary values []byte is enough.
			dest := reflect.New(reflect.PointerTo(reflect.TypeOf(tc.expected)))
			if name == "binary" {
				dest = reflect.New(reflect.TypeOf(tc.expected))
			}
			for row, expected := range []interface{}{tc.expected, nil} {
				cursor.FetchOne(background, dest.Interface())
				var got interface{}
				if !dest.Elem().IsNil() {
					got = reflect.Indirect(dest.Elem()).Interface()
				}
				if cursor.Err != nil || !reflect.DeepEqual(got, expected) {
					t.Errorf("FetchOne, row %d: got %v, want %v, error: %v", row, got, expected, cursor.Err)
				}
			}
		})
	}
}

// This is what's left of a column of a type that Thrift doesn't know. It can be any of them.
func TestUnknownTypeOfColumn(t *testing.T) {
	unknown, known := &hiveserver.TColumn{}, intRows(false, 1).Results.Columns[0]
	_, err := getTotalRows([]*hiveserver.TColumn{unknown, known})
	expectError(t, err, "Unrecognized column type")
	for name, fetch := range map[string]func(*Cursor){
		"RowMap":   func(cursor *Cursor) { cursor.RowMap(background) },
		"FetchOne": func(cursor *Cursor) { cursor.FetchOne(background, nil, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			cursor := &Cursor{queue: []*hiveserver.TColumn{known, unknown}, totalRows: 1, description: [][]string{{"a", ""}, {"b", ""}}}
			fetch(cursor)
			expectError(t, cursor.Err, "Empty column")
		})
	}
}

// Like in SELECT a.id, b.id FROM a JOIN b. The program has to know that the map doesn't have everything.
func TestRowMapWithRepeatedColumns(t *testing.T) {
	column := intRows(false, 1).Results.Columns[0]
	cursor := &Cursor{queue: []*hiveserver.TColumn{column, column}, totalRows: 1, description: [][]string{{"id", "INT_TYPE"}, {"id", "INT_TYPE"}}}
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	row := cursor.RowMap(background)
	log.SetOutput(previous)
	if cursor.Err != nil || len(row) != 1 || row["id"] != int32(1) {
		t.Errorf("got %v, error: %v", row, cursor.Err)
	}
	if !strings.Contains(logs.String(), "please use the FetchOne API") {
		t.Errorf("it should warn about the columns with the same name: %q", logs.String())
	}
}

func TestInvalidMetadataIsReported(t *testing.T) {
	column := func(types ...*hiveserver.TTypeEntry) *hiveserver.TGetResultSetMetadataResp {
		return &hiveserver.TGetResultSetMetadataResp{Status: okStatus(), Schema: &hiveserver.TTableSchema{
			Columns: []*hiveserver.TColumnDesc{{ColumnName: "id", TypeDesc: &hiveserver.TTypeDesc{Types: types}}},
		}}
	}
	run := func(t *testing.T, resp *hiveserver.TGetResultSetMetadataResp) (map[string]interface{}, error) {
		hive := &fakeHive{onMetadata: func() *hiveserver.TGetResultSetMetadataResp { return resp }}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		return cursor.RowMap(background), cursor.Err
	}
	t.Run("no schema", func(t *testing.T) {
		_, err := run(t, &hiveserver.TGetResultSetMetadataResp{Status: okStatus()})
		expectError(t, err)
	})
	t.Run("different number of columns", func(t *testing.T) {
		_, err := run(t, &hiveserver.TGetResultSetMetadataResp{Status: okStatus(), Schema: &hiveserver.TTableSchema{Columns: []*hiveserver.TColumnDesc{}}})
		expectError(t, err)
	})
	for name, resp := range map[string]*hiveserver.TGetResultSetMetadataResp{
		"no type":        column(),
		"not primitive":  column(&hiveserver.TTypeEntry{ArrayEntry: &hiveserver.TArrayTypeEntry{}}),
		"with a warning": column(&hiveserver.TTypeEntry{PrimitiveEntry: &hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_INT_TYPE}}),
	} {
		t.Run(name, func(t *testing.T) {
			if name == "with a warning" {
				resp.Status.StatusCode = hiveserver.TStatusCode_SUCCESS_WITH_INFO_STATUS
			}
			if row, err := run(t, resp); err != nil || row["id"] != int32(1) {
				t.Errorf("unexpected row %v, error: %v", row, err)
			}
		})
	}
}

// --- State of the statements ---

func TestFinished(t *testing.T) {
	inState := func(state hiveserver.TOperationState, message string) *fakeHive {
		return &fakeHive{onExecute: noResultSet, onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			resp := operationInState(state)
			resp.ErrorMessage = &message
			return resp
		}}
	}
	execute := func(t *testing.T, hive *fakeHive) *Cursor {
		cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Execute(background, "INSERT INTO t VALUES (1)", true)
		if cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		return cursor
	}
	t.Run("pending", func(t *testing.T) {
		cursor := execute(t, inState(hiveserver.TOperationState_PENDING_STATE, ""))
		if cursor.Finished() || cursor.Err != nil {
			t.Errorf("a pending statement hasn't finished, error: %v", cursor.Err)
		}
	})
	t.Run("failed", func(t *testing.T) {
		cursor := execute(t, inState(hiveserver.TOperationState_ERROR_STATE, "disk quota exceeded"))
		if !cursor.Finished() {
			t.Error("a statement that failed has finished")
		}
		expectError(t, cursor.Err, "disk quota exceeded")
	})
	t.Run("cancelled in the server", func(t *testing.T) {
		cursor := execute(t, inState(hiveserver.TOperationState_CANCELED_STATE, "killed by the administrator"))
		if !cursor.Finished() {
			t.Error("a cancelled statement has finished")
		}
		expectError(t, cursor.Err, "killed by the administrator")
	})
	t.Run("cancelled with Cancel", func(t *testing.T) {
		cursor := execute(t, inState(hiveserver.TOperationState_CANCELED_STATE, ""))
		if cursor.Cancel(); cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		if !cursor.Finished() || cursor.Err != nil {
			t.Errorf("it was cancelled on purpose, that isn't an error: %v", cursor.Err)
		}
	})
	t.Run("failed before Cancel", func(t *testing.T) {
		cursor := execute(t, inState(hiveserver.TOperationState_ERROR_STATE, "disk quota exceeded"))
		if cursor.Cancel(); cursor.Err != nil {
			t.Fatal(cursor.Err)
		}
		if !cursor.Finished() {
			t.Error("a statement that failed has finished")
		}
		expectError(t, cursor.Err, "disk quota exceeded")
	})
}

func TestIncompleteResponses(t *testing.T) {
	t.Run("fetch without results", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus()}
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		cursor.HasMore(background)
		expectError(t, cursor.Err)
	})
	t.Run("statement without operation", func(t *testing.T) {
		hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) { resp.OperationHandle = nil }}
		cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Exec(background, "SELECT id FROM t")
		expectError(t, cursor.Err)
	})
	t.Run("status without state", func(t *testing.T) {
		hive := &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			return &hiveserver.TGetOperationStatusResp{Status: okStatus()}
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		if !cursor.Finished() || !cursor.HasMore(background) || cursor.Err != nil {
			t.Errorf("the rows should be available, error: %v", cursor.Err)
		}
	})
	t.Run("logs without results", func(t *testing.T) {
		hive := &fakeHive{onLogs: func(int, int64) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus()}
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		if logs := cursor.FetchLogs(); len(logs) != 0 || cursor.Err != nil {
			t.Errorf("there aren't any logs, got %q, error: %v", logs, cursor.Err)
		}
	})
	t.Run("no session", func(t *testing.T) {
		hive := &fakeHive{onOpenSession: func(resp *hiveserver.TOpenSessionResp) { resp.SessionHandle = nil }}
		listener := hive.serveBinary(t, "127.0.0.1:0")
		_, err := Connect("127.0.0.1", listener.port(), listener.auth, listener.configuration())
		expectError(t, err, "didn't return a session")
		expectClosedSockets(t, listener)
	})
	t.Run("rejected session", func(t *testing.T) {
		hive := &fakeHive{onOpenSession: func(resp *hiveserver.TOpenSessionResp) {
			resp.Status, resp.SessionHandle = errorStatus("Connection limit per user reached"), nil
		}}
		listener := hive.serveBinary(t, "127.0.0.1:0")
		_, err := Connect("127.0.0.1", listener.port(), listener.auth, listener.configuration())
		expectError(t, err, "Connection limit per user reached")
		expectClosedSockets(t, listener)
	})
}

// --- Contents of the errors ---

func TestErrorsIncludeServerMessage(t *testing.T) {
	const message, sqlState, code = "Table not found 'missing'", "42S02", 10001
	failure := func() *hiveserver.TStatus { return fullErrorStatus(message, sqlState, code) }
	fail := false // Executing works, what comes later doesn't
	hive := &fakeHive{
		onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
			if statement == "SELECT * FROM missing" {
				resp.Status, resp.OperationHandle = failure(), nil
			}
		},
		onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			resp := operationInState(hiveserver.TOperationState_FINISHED_STATE)
			if fail {
				resp.Status = failure()
			}
			return resp
		},
		onFetch: func(int) *hiveserver.TFetchResultsResp { return &hiveserver.TFetchResultsResp{Status: failure()} },
		onLogs: func(int, int64) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: failure()}
		},
		onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
			return &hiveserver.TGetResultSetMetadataResp{Status: failure()}
		},
		onCancel: failure,
		onClose:  failure,
	}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	for name, call := range map[string]func(*Cursor){
		"Exec":        func(cursor *Cursor) { cursor.Exec(background, "SELECT * FROM missing") },
		"Poll":        func(cursor *Cursor) { cursor.Poll(true) },
		"HasMore":     func(cursor *Cursor) { cursor.HasMore(background) },
		"FetchLogs":   func(cursor *Cursor) { cursor.FetchLogs() },
		"Description": func(cursor *Cursor) { cursor.Description() },
		"Cancel":      func(cursor *Cursor) { cursor.Cancel() },
		"Close":       func(cursor *Cursor) { cursor.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			hive.read(func() { fail = false })
			cursor := listener.execute(t, "SELECT 1")
			hive.read(func() { fail = true })
			call(cursor)
			expectError(t, cursor.Err, message, sqlState, fmt.Sprint(code))
			if cursor.Err != nil && regexp.MustCompile(`0x[0-9a-f]+`).MatchString(cursor.Err.Error()) {
				t.Errorf("the error has memory addresses: %v", cursor.Err)
			}
			if hiveError, ok := cursor.Err.(HiveError); !ok || hiveError.Message != message || hiveError.ErrorCode != code {
				t.Errorf("expected a HiveError with the message and the code, got %T: %v", cursor.Err, cursor.Err)
			}
		})
	}
}

// Statements can also fail while they are running, after being accepted
func TestRuntimeErrorIsHiveError(t *testing.T) {
	const message, tasks = "return code 2 from MapRedTask", `[{"returnValue":2,"errorMsg":"it failed"}]`
	hive := &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(hiveserver.TOperationState_ERROR_STATE)
		text, status, code := message, tasks, int32(2)
		resp.ErrorMessage, resp.TaskStatus, resp.ErrorCode = &text, &status, &code
		return resp
	}}
	cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
	cursor.Exec(background, "INSERT INTO t VALUES (1)")
	hiveError, ok := cursor.Err.(HiveError)
	if !ok || hiveError.Message != message || hiveError.ErrorCode != 2 {
		t.Errorf("expected a HiveError with the message and the code, got %T: %v", cursor.Err, cursor.Err)
	}
	if cursor.Err == nil || cursor.Err.Error() != tasks {
		t.Errorf("the text of the error shouldn't change, got: %v", cursor.Err)
	}
}

// The servers don't always use the same field to explain what happened
func TestRuntimeErrorMessage(t *testing.T) {
	const message = "it failed"
	text := func(value string) *string { return &value }
	for name, tc := range map[string]struct {
		explain  func(resp *hiveserver.TGetOperationStatusResp)
		expected string
	}{
		"message": {func(resp *hiveserver.TGetOperationStatusResp) { resp.ErrorMessage = text(message) }, message},
		"without tasks": {func(resp *hiveserver.TGetOperationStatusResp) {
			resp.TaskStatus, resp.ErrorMessage = text("[]"), text(message)
		}, message},
		"only the tasks":       {func(resp *hiveserver.TGetOperationStatusResp) { resp.TaskStatus = text(message) }, message},
		"message of the reply": {func(resp *hiveserver.TGetOperationStatusResp) { resp.Status.ErrorMessage = text(message) }, message},
		"nothing":              {func(*hiveserver.TGetOperationStatusResp) {}, "gohive: operation in state (TIMEDOUT_STATE) without task status or error message"},
	} {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
				resp := operationInState(hiveserver.TOperationState_TIMEDOUT_STATE)
				tc.explain(resp)
				return resp
			}}
			cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
			cursor.Exec(background, "INSERT INTO t VALUES (1)")
			hiveError, ok := cursor.Err.(HiveError)
			if !ok || hiveError.Message != tc.expected || hiveError.Error() != tc.expected {
				t.Errorf("expected a HiveError with %q, got %T: %v", tc.expected, cursor.Err, cursor.Err)
			}
		})
	}
}

// The programs only see an error if it's in Err
func TestServerClosesTheConnection(t *testing.T) {
	exec := func(cursor *Cursor) { cursor.Exec(background, "SELECT id FROM t") }
	execWithLogs := func(cursor *Cursor) {
		cursor.Logs = make(chan []string, 10)
		exec(cursor)
	}
	for name, tc := range map[string]struct {
		request string
		call    func(*Cursor)
		running bool
	}{
		"Exec":                          {"ExecuteStatement", exec, false},
		"Exec, waiting":                 {"GetOperationStatus", exec, false},
		"Exec, logs while it's running": {"FetchResults", execWithLogs, true},
		"Exec, logs when it finishes":   {"FetchResults", execWithLogs, false},
		"Poll":                          {"GetOperationStatus", func(cursor *Cursor) { cursor.Poll(true) }, false},
		"HasMore":                       {"FetchResults", func(cursor *Cursor) { cursor.HasMore(background) }, false},
		"FetchLogs":                     {"FetchResults", func(cursor *Cursor) { cursor.FetchLogs() }, false},
		"Description":                   {"GetResultSetMetadata", func(cursor *Cursor) { cursor.Description() }, false},
		"Cancel":                        {"CancelOperation", (*Cursor).Cancel, false},
		"Close":                         {"CloseOperation", (*Cursor).Close, false},
	} {
		t.Run(name, func(t *testing.T) {
			var closes atomic.Bool
			hive := &fakeHive{onRequest: func(request string) {
				if request == tc.request && closes.Load() {
					runtime.Goexit() // It closes the connection
				}
			}}
			hive.onStatus = func(int) *hiveserver.TGetOperationStatusResp {
				if tc.running && closes.Load() {
					return operationInState(hiveserver.TOperationState_RUNNING_STATE)
				}
				return operationInState(hiveserver.TOperationState_FINISHED_STATE)
			}
			listener := hive.serveBinary(t, "127.0.0.1:0")
			cursor := listener.execute(t, "SELECT id FROM t")
			closes.Store(true)
			within(t, 3*time.Second, func() { tc.call(cursor) })
			expectError(t, cursor.Err, "EOF")
			if cursor.conn.Close() == nil {
				t.Error("the session can't be closed, it should be an error")
			}
		})
	}
	t.Run("Connect", func(t *testing.T) {
		listener := (&fakeHive{onRequest: func(string) { runtime.Goexit() }}).serveBinary(t, "127.0.0.1:0")
		_, err := Connect("127.0.0.1", listener.port(), listener.auth, listener.configuration())
		expectError(t, err, "EOF")
	})
}

// --- Contexts ---

func TestContextIsDone(t *testing.T) {
	running := func(int) *hiveserver.TGetOperationStatusResp {
		return operationInState(hiveserver.TOperationState_RUNNING_STATE)
	}
	soon := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(background, 50*time.Millisecond)
	}
	check := func(t *testing.T, err error, text string) {
		t.Helper()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("errors.Is should find the error of the context in: %v", err)
		}
		if err == nil || err.Error() != text {
			t.Errorf("the text of the error shouldn't change, got: %v", err)
		}
	}

	t.Run("executing", func(t *testing.T) {
		hive := &fakeHive{onStatus: running, onCancel: func() *hiveserver.TStatus { return errorStatus("it can't be cancelled") }}
		listener := hive.serveBinary(t, "127.0.0.1:0")
		configuration := listener.configuration()
		configuration.PollIntervalInMillis = 60000
		cursor := listener.connect(t, configuration).Cursor()
		ctx, cancel := soon()
		defer cancel()
		within(t, 3*time.Second, func() { cursor.Exec(ctx, "SELECT id FROM t") })
		check(t, cursor.Err, "Context was done before the query was executed")
		hive.read(func() {
			if hive.cancelCalls != 1 || hive.openOperations != 0 {
				t.Errorf("the statement should be cancelled and closed, cancelled=%d open=%d", hive.cancelCalls, hive.openOperations)
			}
		})
	})
	t.Run("fetching", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp { return intRows(false, 1) }}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		ctx, cancel := context.WithTimeout(background, 0)
		defer cancel()
		if !cursor.HasMore(ctx) {
			t.Error("HasMore should return true if there's an error")
		}
		check(t, cursor.Err, "Context is done")
		if cursor.RowMap(background); cursor.Err != nil {
			t.Errorf("the rows can still be read with another context: %v", cursor.Err)
		}
	})
	t.Run("fetching when all the rows have been read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(background)
		defer cancel()
		hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
			if call == 1 {
				return intRows(false, 1, 2)
			}
			cancel()
			return intRows(false)
		}}
		cursor := hive.serveBinary(t, "127.0.0.1:0").execute(t, "SELECT id FROM t")
		count := 0
		for cursor.HasMore(ctx) {
			if cursor.RowMap(ctx); cursor.Err != nil {
				break
			}
			count++
		}
		if cursor.Err != nil || count != 2 {
			t.Errorf("the 2 rows were read before the context ended, got %d, error: %v", count, cursor.Err)
		}
	})
	t.Run("sending logs that nobody reads", func(t *testing.T) {
		cursor := (&fakeHive{onStatus: running}).serveBinary(t, "127.0.0.1:0").cursor(t)
		cursor.Logs = make(chan []string)
		ctx, cancel := soon()
		defer cancel()
		within(t, 3*time.Second, func() { cursor.Exec(ctx, "SELECT id FROM t") })
		check(t, cursor.Err, "Context was done before the query was executed")
	})
	// The same as in binary mode, see TestWithContextSync
	t.Run("before executing in http mode", func(t *testing.T) {
		cursor := (&fakeHive{}).serveHTTP(t, nil).cursor(t)
		ctx, cancel := context.WithCancel(background)
		cancel()
		cursor.Exec(ctx, "SELECT id FROM t")
		expectError(t, cursor.Err, "context canceled")
		if cursor.HasMore(background) || cursor.Err != nil {
			t.Errorf("there's nothing to read, error: %v", cursor.Err)
		}
	})
}

// --- Logs ---

func TestLogsAreComplete(t *testing.T) {
	lines := []string{"1", "2", "3", "4", "5", "6", "7"}
	hive := &fakeHive{onLogs: func(call int, maxRows int64) *hiveserver.TFetchResultsResp {
		batch := lines
		if len(batch) > int(maxRows) {
			batch = lines[:maxRows]
		}
		lines = lines[len(batch):]
		return logLines(batch...)
	}}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	configuration := listener.configuration()
	configuration.FetchSize = 2
	cursor := listener.connect(t, configuration).Cursor()
	logs := make(chan []string, 1) // One message after finishing, a program may not be reading more
	cursor.Logs = logs
	within(t, 3*time.Second, func() { cursor.Exec(background, "SELECT id FROM t") })
	if cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
	if got := <-logs; len(got) != 7 {
		t.Errorf("expected 7 lines, got %v", got)
	}
}

// The logs can be disabled in the server
func TestStatementWorksWithoutLogs(t *testing.T) {
	hive := &fakeHive{onLogs: func(int, int64) *hiveserver.TFetchResultsResp { return fetchError("Couldn't find log") }}
	cursor := hive.serveBinary(t, "127.0.0.1:0").cursor(t)
	cursor.Logs = make(chan []string, 10)
	cursor.Exec(background, "SELECT id FROM t")
	if cursor.Err != nil || !cursor.HasMore(background) {
		t.Errorf("the statement should work without logs, error: %v", cursor.Err)
	}
}

// --- Concurrency ---

// See https://github.com/beltran/gohive/issues/219
func TestCursorsInSeveralGoroutines(t *testing.T) {
	hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp { return intRows(false, 1, 2) }}
	for name, listener := range map[string]*trackingListener{
		"binary": hive.serveBinary(t, "127.0.0.1:0"),
		"http":   hive.serveHTTP(t, nil),
	} {
		t.Run(name, func(t *testing.T) {
			conn := listener.connect(t, listener.configuration())
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					cursor := conn.Cursor()
					for j := 0; j < 10; j++ {
						var id int32
						cursor.Exec(background, "SELECT id FROM t")
						if cursor.Err == nil {
							cursor.FetchOne(background, &id)
						}
						if cursor.Err != nil || id != 1 {
							t.Errorf("expected the first row, got %d, error: %v", id, cursor.Err)
							return
						}
					}
				}()
			}
			within(t, 20*time.Second, wg.Wait)
		})
	}
}

// A program normally has only one configuration
func TestConfigurationCanBeShared(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	configuration := listener.configuration()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := Connect("127.0.0.1", listener.port(), listener.auth, configuration)
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		}()
	}
	wg.Wait()
	if configuration.Username == "" || configuration.Password != "x" {
		t.Errorf("the configuration should have the default credentials: %q %q", configuration.Username, configuration.Password)
	}
}

// --- Connecting ---

func TestConnectionReleasesSockets(t *testing.T) {
	for name, serve := range map[string]func(*fakeHive) *trackingListener{
		"binary": func(hive *fakeHive) *trackingListener { return hive.serveBinary(t, "127.0.0.1:0") },
		"http":   func(hive *fakeHive) *trackingListener { return hive.serveHTTP(t, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{}
			listener := serve(hive)
			cursor := listener.execute(t, "SELECT id FROM t")
			if accepted, _ := listener.counts(); accepted != 1 {
				t.Errorf("a connection should use 1 socket, it used %d", accepted)
			}
			if err := cursor.conn.Close(); err != nil {
				t.Fatal(err)
			}
			expectClosedSockets(t, listener)
		})
		t.Run(name+" when connecting fails", func(t *testing.T) {
			hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
				resp.Status, resp.OperationHandle = errorStatus("Database does not exist"), nil
			}}
			listener := serve(hive)
			configuration := listener.configuration()
			configuration.Database = "missing"
			_, err := Connect("127.0.0.1", listener.port(), listener.auth, configuration)
			expectError(t, err)
			expectClosedSockets(t, listener)
			hive.read(func() {
				if hive.closedSessions != 1 {
					t.Errorf("expected the session to be closed once, got %d", hive.closedSessions)
				}
			})
		})
		t.Run(name+" when the session can't be closed", func(t *testing.T) {
			listener := serve(&fakeHive{onCloseSession: func() *hiveserver.TStatus { return errorStatus("can't delete the directory") }})
			expectError(t, listener.connect(t, listener.configuration()).Close(), "can't delete the directory")
			expectClosedSockets(t, listener)
		})
	}
	t.Run("the server rejects the credentials", func(t *testing.T) {
		listener := serveSASL(t, func(conn net.Conn) {
			writeSASL(conn, BAD, "wrong password")
			io.Copy(io.Discard, conn) // Until the client closes it
		})
		_, err := Connect("127.0.0.1", listener.port(), listener.auth, listener.configuration())
		expectError(t, err, "wrong password")
		expectClosedSockets(t, listener)
	})
}

func TestServerCannotBeReached(t *testing.T) {
	listener := newTrackingListener(t, "127.0.0.1:0")
	listener.Close()
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			listener.transport = transport
			_, err := Connect("127.0.0.1", listener.port(), listener.auth, listener.configuration())
			expectError(t, err, "connection refused")
		})
	}
	t.Run("metastore", func(t *testing.T) {
		_, err := ConnectToMetastore("127.0.0.1", listener.port(), "NONE", nil)
		expectError(t, err, "connection refused")
	})
}

func TestInvalidConfigurationReturnsError(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	for name, test := range map[string]struct{ transport, auth string }{
		"auth":      {"binary", "WRONG"},
		"http auth": {"http", "WRONG"},
		"transport": {"wrong", "NONE"},
	} {
		t.Run(name, func(t *testing.T) {
			configuration := NewConnectConfiguration()
			configuration.TransportMode = test.transport
			_, err := Connect("127.0.0.1", listener.port(), test.auth, configuration)
			expectError(t, err)
		})
		t.Run("metastore "+name, func(t *testing.T) {
			configuration := NewMetastoreConnectConfiguration()
			configuration.TransportMode = test.transport
			_, err := ConnectToMetastore("127.0.0.1", listener.port(), test.auth, configuration)
			expectError(t, err)
		})
	}
	t.Run("host in http mode", func(t *testing.T) {
		configuration := NewConnectConfiguration()
		configuration.TransportMode = "http"
		_, err := Connect("my host", 10000, "NONE", configuration)
		expectError(t, err, "invalid character")
	})
	t.Run("sasl mechanism", func(t *testing.T) {
		_, err := NewTSaslTransport(thrift.NewTMemoryBuffer(), "localhost", "WRONG", nil, DEFAULT_MAX_LENGTH)
		expectError(t, err)
	})
	t.Run("zookeeper without configuration", func(t *testing.T) {
		_, err := ConnectZookeeper("127.0.0.1:1", "NONE", nil)
		expectError(t, err)
	})
	expectClosedSockets(t, listener)
}

func TestMetastoreConfiguration(t *testing.T) {
	for name, test := range map[string]struct {
		host          string
		configuration *MetastoreConnectConfiguration
	}{
		"nil":   {"127.0.0.1", nil},
		"empty": {"127.0.0.1", &MetastoreConnectConfiguration{}},
		"IPv6":  {"::1", NewMetastoreConnectConfiguration()},
	} {
		t.Run(name, func(t *testing.T) {
			listener := newTrackingListener(t, net.JoinHostPort(test.host, "0"))
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					io.Copy(io.Discard, conn)
					conn.Close()
				}
			}()
			client, err := ConnectToMetastore(test.host, listener.port(), "NOSASL", test.configuration)
			if err != nil {
				t.Fatal(err)
			}
			client.Close()
			expectClosedSockets(t, listener)
		})
	}
}

func TestIPv6Host(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "[::1]:0")
	for _, host := range []string{"::1", "[::1]"} {
		conn, err := Connect(host, listener.port(), listener.auth, listener.configuration())
		if err != nil {
			t.Errorf("%s: %v", host, err)
			continue
		}
		conn.Close()
	}
	expected := []map[string]string{{"host": "2001:db8::1", "port": "10000"}, {"host": "2001:db8::2", "port": "10000"}}
	if got := parseHiveServer2Info([]string{"serverUri=2001:db8::1:10000", "serverUri=[2001:db8::2]:10000"}); !reflect.DeepEqual(got, expected) {
		t.Errorf("wrong servers in zookeeper: %v", got)
	}
}

// --- HTTP mode ---

func TestHTTPRequests(t *testing.T) {
	var mu sync.Mutex
	var path, username, password string
	listener := (&fakeHive{}).serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		path = r.URL.Path
		username, password, _ = r.BasicAuth()
	})
	connect := func(t *testing.T, auth string, configuration *ConnectConfiguration) {
		t.Helper()
		if _, err := Connect("127.0.0.1", listener.port(), auth, configuration); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("path", func(t *testing.T) {
		configuration := listener.configuration()
		configuration.HTTPPath = "gateway/hive%20one"
		connect(t, "NONE", configuration)
		mu.Lock()
		defer mu.Unlock()
		if path != "/gateway/hive one" {
			t.Errorf("wrong path: %q", path)
		}
	})
	// All of them use basic authentication, except Kerberos
	for _, auth := range []string{"NONE", "LDAP", "CUSTOM", "NOSASL"} {
		t.Run(auth, func(t *testing.T) {
			configuration := listener.configuration()
			configuration.Username, configuration.Password = "a user", "p+ss w@rd/%"
			connect(t, auth, configuration)
			mu.Lock()
			defer mu.Unlock()
			if username != configuration.Username || password != configuration.Password {
				t.Errorf("wrong credentials: %q %q", username, password)
			}
		})
	}
}

func TestHTTPConnectTimeout(t *testing.T) {
	configuration := NewConnectConfiguration()
	configuration.TransportMode = "http"
	configuration.ConnectTimeout = 50 * time.Millisecond
	configuration.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		<-ctx.Done() // Like a server that doesn't answer
		return nil, ctx.Err()
	}
	within(t, 3*time.Second, func() {
		_, err := Connect("127.0.0.1", 10000, "NONE", configuration)
		expectError(t, err, "deadline exceeded")
	})
}

func TestHTTPCookies(t *testing.T) {
	var mu sync.Mutex
	var received string
	listener := (&fakeHive{}).serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		received = strings.Join(r.Header["Cookie"], "|")
		http.SetCookie(w, &http.Cookie{Name: "hive.server2.auth", Value: "token"})
	})
	cursor := listener.execute(t, "SELECT 1")
	for i := 0; i < 20; i++ {
		cursor.Exec(background, "SELECT 1")
	}
	mu.Lock()
	defer mu.Unlock()
	if received != "hive.server2.auth=token" {
		t.Errorf("the cookie should be sent once, got %q", received)
	}
	// If they accumulate each request is slower than the previous one
	if kept := cursor.conn.transport.(*thrift.THttpClient).GetHeader("Cookie"); len(kept) > 100 {
		t.Errorf("the connection keeps %d bytes of cookies: %.80s...", len(kept), kept)
	}
}

// --- TLS ---

func selfSignedCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotAfter:     time.Now().Add(time.Hour),
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{certificate}, PrivateKey: key}
}

// serveTLS adds TLS to another server. If a client doesn't use TLS it returns what it sent.
func serveTLS(t *testing.T, backend *trackingListener, serverConfig *tls.Config) (port int, plaintext chan string) {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
	plaintext = make(chan string, 10)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				first := make([]byte, 1)
				if _, err := io.ReadFull(conn, first); err != nil {
					return
				}
				if first[0] != 0x16 { // The type of a TLS handshake
					rest := make([]byte, 512)
					n, _ := conn.Read(rest)
					plaintext <- string(first) + string(rest[:n])
					return
				}
				secure := tls.Server(&prefixedConn{Conn: conn, prefix: first}, serverConfig)
				inner, err := net.Dial("tcp", backend.Addr().String())
				if err != nil {
					return
				}
				defer inner.Close()
				go io.Copy(inner, secure)
				io.Copy(secure, inner)
			}()
		}
	}()
	return listener.port(), plaintext
}

type prefixedConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixedConn) Read(buf []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(buf, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(buf)
}

func TestTLS(t *testing.T) {
	certificate := selfSignedCertificate(t)
	roots := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots.AddCert(leaf)
	binaryMode := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	port, plaintext := serveTLS(t, binaryMode, &tls.Config{Certificates: []tls.Certificate{certificate}})
	configuration := func() *ConnectConfiguration {
		configuration := binaryMode.configuration()
		configuration.TLSConfig = &tls.Config{RootCAs: roots}
		return configuration
	}
	dialTCP := (&net.Dialer{}).DialContext
	checkAuth := func(t *testing.T, port int, auth string, configuration *ConnectConfiguration) {
		t.Helper()
		within(t, 5*time.Second, func() {
			conn, err := Connect("localhost", port, auth, configuration)
			select {
			case sent := <-plaintext:
				t.Errorf("this was sent without encrypting: %q", sent)
			default:
			}
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		})
	}
	check := func(t *testing.T, port int, configuration *ConnectConfiguration) {
		t.Helper()
		checkAuth(t, port, binaryMode.auth, configuration)
	}

	t.Run("without DialContext", func(t *testing.T) { check(t, port, configuration()) })
	t.Run("with DialContext", func(t *testing.T) {
		configuration := configuration()
		configuration.DialContext = dialTCP
		check(t, port, configuration)
	})
	t.Run("DialContext already uses TLS", func(t *testing.T) {
		configuration := configuration()
		configuration.DialContext = (&tls.Dialer{Config: configuration.TLSConfig}).DialContext
		check(t, port, configuration)
	})
	t.Run("DialContext already uses TLS and returns another type", func(t *testing.T) {
		type wrapper struct{ *tls.Conn }
		configuration := configuration()
		dialTLS := (&tls.Dialer{Config: configuration.TLSConfig}).DialContext
		configuration.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialTLS(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return wrapper{conn.(*tls.Conn)}, nil
		}
		check(t, port, configuration)
	})
	// Thrift accepts it unless the configuration says otherwise, and there are old servers that need it
	t.Run("old version of TLS", func(t *testing.T) {
		httpMode := (&fakeHive{}).serveHTTP(t, nil)
		for name, backend := range map[string]*trackingListener{"binary": binaryMode, "http": httpMode} {
			port, _ := serveTLS(t, backend, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS10})
			for dialName, dial := range map[string]DialContextFunc{"": nil, " with DialContext": dialTCP} {
				t.Run(name+dialName, func(t *testing.T) {
					configuration := backend.configuration()
					configuration.TLSConfig = &tls.Config{RootCAs: roots}
					configuration.DialContext = dial
					checkAuth(t, port, backend.auth, configuration)
				})
			}
		}
	})
	t.Run("invalid certificate", func(t *testing.T) {
		configuration := configuration()
		configuration.TLSConfig.RootCAs = x509.NewCertPool()
		configuration.DialContext = dialTCP
		_, err := Connect("localhost", port, "NOSASL", configuration)
		expectError(t, err, "certificate")
	})
	t.Run("the configuration can be shared", func(t *testing.T) {
		configuration := configuration()
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				check(t, port, configuration)
			}()
		}
		wg.Wait()
	})
}

// --- SASL ---

// serveSASL reads the first messages of each client and calls reply.
func serveSASL(t *testing.T, reply func(conn net.Conn)) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
	listener.auth = "NONE"
	listener.serve(func(conn net.Conn) {
		readSASL(conn)
		readSASL(conn)
		reply(conn)
	})
	return listener
}

func readSASL(conn net.Conn) string {
	header := make([]byte, 5)
	if _, err := io.ReadFull(conn, header); err != nil {
		return ""
	}
	body := make([]byte, binary.BigEndian.Uint32(header[1:]))
	io.ReadFull(conn, body)
	return string(body)
}

func writeSASL(conn net.Conn, status byte, body string) {
	header := binary.BigEndian.AppendUint32([]byte{status}, uint32(len(body)))
	conn.Write(append(header, body...))
}

func openSASL(t *testing.T, mechanism string, reply func(conn net.Conn)) error {
	t.Helper()
	configuration := map[string]string{"service": "hive", "username": "user", "password": "secret"}
	socket := thrift.NewTSocketConf(serveSASL(t, reply).Addr().String(), nil)
	transport, err := NewTSaslTransport(socket, "default", mechanism, configuration, DEFAULT_MAX_LENGTH)
	if err != nil {
		t.Fatal(err)
	}
	within(t, 5*time.Second, func() { err = transport.Open() })
	transport.Close()
	return err
}

func TestSaslNegotiation(t *testing.T) {
	t.Run("the server closes the connection", func(t *testing.T) {
		expectError(t, openSASL(t, "PLAIN", func(conn net.Conn) {}), "EOF")
	})
	// It would wait for a message of more than 1 GB
	t.Run("the server doesn't use SASL", func(t *testing.T) {
		done := make(chan struct{})
		defer close(done)
		expectError(t, openSASL(t, "PLAIN", func(conn net.Conn) {
			conn.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
			<-done
		}), "Bad SASL negotiation")
	})
	t.Run("the server rejects the client", func(t *testing.T) {
		expectError(t, openSASL(t, "PLAIN", func(conn net.Conn) { writeSASL(conn, BAD, "wrong password") }), "Bad SASL negotiation status: 3 (wrong password)")
	})
	// Hive sends the last challenge together with the end of the negotiation
	t.Run("DIGEST-MD5", func(t *testing.T) {
		digest := func(respond func(rspauth string) string) error {
			return openSASL(t, "DIGEST-MD5", func(conn net.Conn) {
				writeSASL(conn, OK, digestChallenge)
				writeSASL(conn, COMPLETE, "rspauth="+respond(digestResponse(readSASL(conn))))
			})
		}
		if err := digest(func(rspauth string) string { return rspauth }); err != nil {
			t.Errorf("the credentials were right: %v", err)
		}
		expectError(t, digest(func(string) string { return "wrong" }), "authenticate failed")
	})
	t.Run("DIGEST-MD5 with a server that doesn't know the password", func(t *testing.T) {
		expectError(t, openSASL(t, "DIGEST-MD5", func(conn net.Conn) {
			writeSASL(conn, OK, digestChallenge)
			readSASL(conn)
			writeSASL(conn, OK, "rspauth=wrong")
		}), "authenticate failed")
		expectError(t, openSASL(t, "DIGEST-MD5", func(conn net.Conn) { writeSASL(conn, COMPLETE, "") }), "erroneously indicated")
	})
}

func TestDigestMD5(t *testing.T) {
	hive := &fakeHive{}
	listener := serveSASL(t, func(conn net.Conn) {
		writeSASL(conn, OK, digestChallenge)
		writeSASL(conn, OK, "rspauth="+digestResponse(readSASL(conn)))
		readSASL(conn)
		hive.replySASL(conn)
	})
	listener.auth = "DIGEST-MD5"
	configuration := listener.configuration()
	configuration.Username, configuration.Password = "user", "secret"
	cursor := listener.connect(t, configuration).Cursor()
	cursor.Exec(background, "SELECT id FROM t")
	if !cursor.HasMore(background) || cursor.Err != nil {
		t.Errorf("the rows weren't fetched, error: %v", cursor.Err)
	}
}

const digestChallenge = `realm="default",nonce="abc",qop="auth",charset=utf-8,algorithm=md5-sess`

// digestResponse is what the server sends to prove that it also knows the password, see RFC 2831.
func digestResponse(request string) string {
	field := func(name string) string {
		return regexp.MustCompile(`(?:^|,)` + name + `="?([^",]*)`).FindStringSubmatch(request)[1]
	}
	hash := func(text string) string {
		sum := md5.Sum([]byte(text))
		return string(sum[:])
	}
	hexHash := func(text string) string { return hex.EncodeToString([]byte(hash(text))) }
	a1 := hash("user:default:secret") + ":" + field("nonce") + ":" + field("cnonce")
	return hexHash(strings.Join([]string{hexHash(a1), field("nonce"), field("nc"), field("cnonce"), field("qop"), hexHash(":" + field("digest-uri"))}, ":"))
}

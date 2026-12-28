package gohive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/beltran/gohive/v2/hiveserver"
)

// logRows is a reply with lines of the log. Without any there aren't more for now.
func logRows(lines ...string) *hiveserver.TFetchResultsResp {
	rows := intRows(false)
	rows.Results.Columns = []*hiveserver.TColumn{{StringVal: &hiveserver.TStringColumn{Values: lines, Nulls: []byte{}}}}
	return rows
}

func impalaInfo() (*hiveserver.TGetInfoResp, error) {
	info := infoWithStatus(okStatus())
	name := "Impala"
	info.InfoValue.StringValue = &name
	return info, nil
}

// readAll runs a query and returns its number of rows.
func readAll(ctx context.Context, db *sql.DB) (count int, err error) {
	rows, err := db.QueryContext(ctx, "SELECT id FROM t")
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		count++
	}
	return count, rows.Err()
}

func TestSettings(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	settings := map[string]string{"a": "1", "b": "1"}
	ctx := WithSettings(context.Background(), settings)
	settings["a"] = "changed later"
	// The first one opens the connection, and its USE doesn't have the settings
	if _, err := db.ExecContext(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(WithSettings(ctx, map[string]string{"b": "2", "c": "2"}), "second")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if _, err := db.ExecContext(ctx, "third"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("fourth"); err != nil {
		t.Fatal(err)
	}
	want := []map[string]string{nil, {"a": "1", "b": "1"}, {"a": "1", "b": "2", "c": "2"}, {"a": "1", "b": "1"}, nil}
	hive.read(func() {
		if len(hive.settings) != len(want) {
			t.Fatalf("got the settings of %d statements: %v", len(hive.settings), hive.statements)
		}
		for i, got := range hive.settings {
			if len(got)+len(want[i]) > 0 && !reflect.DeepEqual(got, want[i]) {
				t.Errorf("%s: got %v, want %v", hive.statements[i], got, want[i])
			}
		}
		if hive.asyncCalls != 0 || hive.infoCalls != 0 {
			t.Errorf("the settings don't need anything else, got %d and %d requests", hive.asyncCalls, hive.infoCalls)
		}
	})
}

func TestQueryID(t *testing.T) {
	for name, test := range map[string]struct {
		hive     *fakeHive
		expected []string
	}{
		"hive":   {&fakeHive{}, []string{"hive_1"}},
		"impala": {&fakeHive{onInfo: impalaInfo}, []string{"3736353433323130:6665646362613938"}},
		"unknown server": {&fakeHive{onInfo: func() (*hiveserver.TGetInfoResp, error) {
			return nil, errors.New("not supported")
		}}, []string{"hive_1"}},
		"empty": {&fakeHive{onQueryID: func() (*hiveserver.TGetQueryIdResp, error) {
			return &hiveserver.TGetQueryIdResp{}, nil
		}}, nil},
		"not supported": {&fakeHive{onQueryID: func() (*hiveserver.TGetQueryIdResp, error) {
			return nil, errors.New("not supported")
		}}, nil},
	} {
		for _, transport := range []string{"binary", "http"} {
			t.Run(name+" "+transport, func(t *testing.T) {
				t.Parallel()
				hive := &fakeHive{onInfo: test.hive.onInfo, onQueryID: test.hive.onQueryID, queryTime: 300 * time.Millisecond}
				db := openDB(t, hive.serveDSN(t, transport))
				if err := db.Ping(); err != nil {
					t.Fatal(err)
				}
				var ids []string
				var after time.Duration
				start := time.Now()
				count, err := readAll(WithQueryID(context.Background(), func(id string) {
					ids = append(ids, id)
					after = time.Since(start)
				}), db)
				if err != nil || count != 2 {
					t.Errorf("got %d rows, error: %v", count, err)
				}
				if !reflect.DeepEqual(ids, test.expected) {
					t.Errorf("got %q, want %q", ids, test.expected)
				}
				if after > 250*time.Millisecond {
					t.Errorf("it should be known while the statement runs, not after %v", after)
				}
			})
		}
	}
}

func TestLogs(t *testing.T) {
	replies := map[int]*hiveserver.TFetchResultsResp{1: logRows("one", "two"), 2: logRows(), 3: logRows("three"), 4: logRows("four")}
	onLogs := func(call int) *hiveserver.TFetchResultsResp {
		if reply := replies[call]; reply != nil {
			return reply
		}
		return logRows()
	}
	// It hasn't finished the first two times that it's asked
	running := func(last hiveserver.TOperationState) func(call int) *hiveserver.TGetOperationStatusResp {
		states := []hiveserver.TOperationState{hiveserver.TOperationState_INITIALIZED_STATE, hiveserver.TOperationState_PENDING_STATE, last}
		return func(call int) *hiveserver.TGetOperationStatusResp {
			return operationInState(states[min(call, len(states))-1])
		}
	}
	all := []string{"one", "two", "three", "four"}
	fails := func(call int) *hiveserver.TFetchResultsResp {
		if call == 1 {
			return logRows("one")
		}
		return &hiveserver.TFetchResultsResp{Status: errorStatus("there isn't a log")}
	}
	for name, test := range map[string]struct {
		hive     *fakeHive
		expected []string
		calls    int
		err      string
	}{
		"finishes": {&fakeHive{onLogs: onLogs, onStatus: running(hiveserver.TOperationState_FINISHED_STATE)}, all, 5, ""},
		"fails":    {&fakeHive{onLogs: onLogs, onStatus: running(hiveserver.TOperationState_ERROR_STATE)}, all, 5, "Error while executing query"},
		"without state": {&fakeHive{onLogs: onLogs, onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			return &hiveserver.TGetOperationStatusResp{Status: okStatus()}
		}}, []string{"one", "two"}, 2, ""},
		"logs fail": {&fakeHive{onLogs: fails, onStatus: running(hiveserver.TOperationState_FINISHED_STATE)}, []string{"one"}, 2, ""},
		"without results": {&fakeHive{onStatus: running(hiveserver.TOperationState_FINISHED_STATE), onLogs: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus()}
		}}, nil, 3, ""},
		"without text": {&fakeHive{onStatus: running(hiveserver.TOperationState_FINISHED_STATE), onLogs: func(int) *hiveserver.TFetchResultsResp {
			return intRows(false, 1)
		}}, nil, 3, ""},
		"impala": {&fakeHive{onLogs: onLogs, onInfo: impalaInfo}, nil, 0, ""},
		"unknown server": {&fakeHive{onLogs: onLogs, onInfo: func() (*hiveserver.TGetInfoResp, error) {
			return infoWithStatus(errorStatus("not supported")), nil
		}}, nil, 0, ""},
	} {
		t.Run(name, func(t *testing.T) {
			db := openDB(t, binaryDSN(test.hive.serveBinary(t, "127.0.0.1:0"))+"&pollInterval=1ms")
			var lines []string
			ctx := WithLogs(context.Background(), func(line string) { lines = append(lines, line) })
			count, err := readAll(ctx, db)
			if test.err != "" {
				expectError(t, err, test.err)
			} else if err != nil || count != 2 {
				t.Errorf("the statement should work, got %d rows, error: %v", count, err)
			}
			if !reflect.DeepEqual(lines, test.expected) {
				t.Errorf("got %q, want %q", lines, test.expected)
			}
			test.hive.read(func() {
				if test.hive.logCalls != test.calls || test.hive.infoCalls != 1 {
					t.Errorf("got %d requests for logs and %d for the name, want %d and 1", test.hive.logCalls, test.hive.infoCalls, test.calls)
				}
				test.hive.logCalls, test.hive.statusCalls, test.hive.fetchCalls = 0, 0, 0
			})
			// Without the option there aren't more requests
			readAll(context.Background(), db)
			test.hive.read(func() {
				if test.hive.logCalls != 0 || test.hive.infoCalls != 1 {
					t.Errorf("got %d requests for logs and %d for the name", test.hive.logCalls, test.hive.infoCalls)
				}
			})
		})
	}
}

// The options are together in the context, and the ones of a statement with an ended context aren't used.
func TestStatementOptionsAndContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hive := &fakeHive{
		onLogs: func(int) *hiveserver.TFetchResultsResp { return logRows("line") },
		onStatus: func(call int) *hiveserver.TGetOperationStatusResp {
			if call == 4 {
				cancel()
			}
			return operationInState(hiveserver.TOperationState_RUNNING_STATE)
		},
	}
	db := OpenDB(Config{Host: "127.0.0.1", Port: hive.serveBinary(t, "127.0.0.1:0").port(), Auth: "NOSASL", PollInterval: time.Millisecond})
	defer db.Close()
	var ids, lines int
	ctx = WithSettings(WithLogs(WithQueryID(ctx, func(string) { ids++ }), func(string) { lines++ }), map[string]string{"a": "1"})
	within(t, 5*time.Second, func() {
		if _, err := db.ExecContext(ctx, "INSERT"); !errors.Is(err, context.Canceled) {
			t.Errorf("got error %v, want %v", err, context.Canceled)
		}
	})
	if ids != 1 || lines != 3 {
		t.Errorf("got %d IDs and %d lines", ids, lines)
	}
	hive.read(func() {
		if hive.cancelCalls != 1 || hive.openOperations != 0 || hive.settings[0]["a"] != "1" {
			t.Errorf("got %d cancellations, %d open operations, settings %v", hive.cancelCalls, hive.openOperations, hive.settings)
		}
	})
}

func TestServerTimeout(t *testing.T) {
	for _, test := range []struct {
		option   string
		timeout  time.Duration
		expected int64
	}{
		{"", time.Minute, 0},
		{"&serverTimeout=true", 0, 0},
		{"&serverTimeout=true", 90*time.Second + 500*time.Millisecond, 91},
		{"&serverTimeout=true", 500 * time.Millisecond, 1},
	} {
		hive := &fakeHive{onExecute: noResultSet}
		db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))+test.option)
		ctx, cancel := context.WithCancel(context.Background())
		if test.timeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, test.timeout)
		}
		if _, err := db.ExecContext(ctx, "INSERT"); err != nil {
			t.Error(err)
		}
		cancel()
		hive.read(func() {
			if got := hive.serverTimeouts[1]; got != test.expected {
				t.Errorf("%q with %v: got %d, want %d", test.option, test.timeout, got, test.expected)
			}
		})
	}
}

func TestServerStopsTheStatement(t *testing.T) {
	for _, test := range []struct {
		state    hiveserver.TOperationState
		timeout  time.Duration
		expected bool // Whether it's because of the time
	}{
		{hiveserver.TOperationState_TIMEDOUT_STATE, time.Minute, true},
		{hiveserver.TOperationState_CANCELED_STATE, time.Minute, false},
		{hiveserver.TOperationState_CANCELED_STATE, -time.Second, true}, // Kyuubi
		{hiveserver.TOperationState_ERROR_STATE, -time.Second, false},
	} {
		hive := &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp { return operationInState(test.state) }}
		db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		// With a context that doesn't end, the reply is always the one of the server
		_, err := db.ExecContext(deadlineOnly{t.Context(), time.Now().Add(test.timeout)}, "INSERT")
		var hiveErr HiveError
		if errors.Is(err, context.DeadlineExceeded) != test.expected || !errors.As(err, &hiveErr) {
			t.Errorf("%+v: got error %v", test, err)
		}
		expectError(t, err, test.state.String())
	}
}

func ExampleWithQueryID() {
	ctx := WithQueryID(context.Background(), func(id string) { fmt.Println("running", id) })
	statementOptionsFrom(ctx).onQueryID("hive_20261227")
	// Output: running hive_20261227
}

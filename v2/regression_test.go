package gohive

import (
	"context"
	"crypto/md5"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/v2/hive_metastore"
	"github.com/beltran/gohive/v2/hiveserver"
)

func openDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("hive", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return db
}

func noResultSet(statement string, resp *hiveserver.TExecuteStatementResp) {
	resp.OperationHandle.HasResultSet = false
}

func expectError(t *testing.T, err error, expected string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), expected) {
		t.Errorf("the error should include %q: %v", expected, err)
	}
}

func expectClosedSockets(t *testing.T, listener *trackingListener) {
	t.Helper()
	eventually(t, "all the sockets to be closed", func() bool {
		_, open := listener.counts()
		return open == 0
	})
}

// --- Resources that weren't released ---

func TestCloseReleasesSessionAndSockets(t *testing.T) {
	for _, mode := range []string{"binary", "http"} {
		t.Run(mode, func(t *testing.T) {
			hive := &fakeHive{}
			var listener *trackingListener
			var dsn string
			if mode == "http" {
				listener = hive.serveHTTP(t, nil)
				dsn = httpDSN(listener)
			} else {
				listener = hive.serveBinary(t, "127.0.0.1:0")
				dsn = binaryDSN(listener)
			}
			db := openDB(t, dsn)
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			if accepted, _ := listener.counts(); accepted != 1 {
				t.Errorf("one connection should use 1 socket, it used %d", accepted)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			hive.read(func() {
				if hive.closedSessions != 1 {
					t.Errorf("expected the session to be closed once, got %d", hive.closedSessions)
				}
			})
			eventually(t, "all the sockets to be closed", func() bool {
				_, open := listener.counts()
				return open == 0
			})
		})
	}
}

func TestFailedConnectReleasesSessionAndSocket(t *testing.T) {
	hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
		resp.Status = errorStatus("Database does not exist: default")
		resp.OperationHandle = nil
	}}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	err := openDB(t, binaryDSN(listener)).Ping()
	if err == nil || !strings.Contains(err.Error(), "Database does not exist") {
		t.Fatalf("expected the error for the database, got: %v", err)
	}
	eventually(t, "the socket to be closed", func() bool {
		_, open := listener.counts()
		return open == 0
	})
	hive.read(func() {
		if hive.closedSessions != 1 {
			t.Errorf("expected the session to be closed once, got %d", hive.closedSessions)
		}
	})
}

func TestExecClosesOperation(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	for i := 0; i < 5; i++ {
		if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
			t.Fatal(err)
		}
	}
	hive.read(func() {
		if hive.openOperations != 0 {
			t.Errorf("%d operations were left open in the server", hive.openOperations)
		}
	})
}

// Impala runs the statement in the background even if RunAsync is false, closing
// the operation before it's finished would cancel it.
func TestExecWaitsForOperationToFinish(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	openWhilePolling := true
	hive.onStatus = func(call int) *hiveserver.TGetOperationStatusResp {
		openWhilePolling = openWhilePolling && hive.openOperations == 1
		if call < 3 {
			return operationInState(hiveserver.TOperationState_RUNNING_STATE)
		}
		return operationInState(hiveserver.TOperationState_FINISHED_STATE)
	}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	hive.read(func() {
		if hive.statusCalls != 3 || !openWhilePolling {
			t.Errorf("the operation should be closed after finishing, calls=%d open=%v", hive.statusCalls, openWhilePolling)
		}
	})
}

func TestExecReportsBackgroundFailure(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet, onStatus: func(int) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(hiveserver.TOperationState_ERROR_STATE)
		message, sqlState, code := "disk quota exceeded", "08S01", int32(2)
		resp.ErrorMessage, resp.SqlState, resp.ErrorCode = &message, &sqlState, &code
		return resp
	}}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	_, err := db.Exec("INSERT INTO t VALUES (1)")
	expectError(t, err, "Error while executing query: ERROR_STATE SqlState:08S01 ErrorCode:2 ErrorMessage:disk quota exceeded")
	expectHiveError(t, err, HiveError{Message: "disk quota exceeded", ErrorCode: 2, SQLState: "08S01"})
	hive.read(func() {
		if hive.openOperations != 0 {
			t.Errorf("%d operations were left open in the server", hive.openOperations)
		}
	})
}

func TestErrorsWhileClosing(t *testing.T) {
	fails := func() *hiveserver.TStatus { return errorStatus("can't delete the directory") }
	t.Run("operation", func(t *testing.T) {
		hive := &fakeHive{onExecute: noResultSet, onClose: fails}
		db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
		if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
			t.Errorf("the statement had finished, it isn't an error: %v", err)
		}
	})
	t.Run("session", func(t *testing.T) {
		hive := &fakeHive{onCloseSession: fails}
		listener := hive.serveBinary(t, "127.0.0.1:0")
		conn, err := (&Driver{}).Open(binaryDSN(listener))
		if err != nil {
			t.Fatal(err)
		}
		expectError(t, conn.Close(), "can't delete the directory")
		expectClosedSockets(t, listener)
		if err := conn.Close(); err != nil {
			t.Errorf("it was already closed: %v", err)
		}
		hive.read(func() {
			if hive.closedSessions != 1 {
				t.Errorf("expected the session to be closed once, got %d", hive.closedSessions)
			}
		})
	})
}

// --- Panics ---

// --- Queries whose context ends ---

func TestQueryStopsWhenContextEnds(t *testing.T) {
	run := map[string]func(ctx context.Context, db *sql.DB) error{
		"query": func(ctx context.Context, db *sql.DB) error {
			rows, err := db.QueryContext(ctx, "SELECT * FROM t")
			if err == nil {
				rows.Close()
			}
			return err
		},
		"exec": func(ctx context.Context, db *sql.DB) error {
			_, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1)")
			return err
		},
	}
	for _, transport := range []string{"binary", "http"} {
		for name, fn := range run {
			for _, expected := range []error{context.DeadlineExceeded, context.Canceled} {
				t.Run(transport+"/"+name+"/"+expected.Error(), func(t *testing.T) {
					hive := &fakeHive{}
					db := openDB(t, hive.serveDSN(t, transport))
					if err := db.Ping(); err != nil {
						t.Fatal(err)
					}
					hive.read(func() { hive.queryTime = 3 * time.Second })

					ctx, cancel := endingContext(expected, 300*time.Millisecond)
					defer cancel()

					start := time.Now()
					err := fn(ctx, db)
					if !errors.Is(err, expected) {
						t.Errorf("got error %v, want %v", err, expected)
					}
					if elapsed := time.Since(start); elapsed > 2*time.Second {
						t.Errorf("it returned after %s, it should do it when the context ends", elapsed)
					}
					hive.read(func() {
						if hive.cancelCalls != 1 || hive.openOperations != 0 {
							t.Errorf("the query should be cancelled and closed in the server, cancelled=%d open=%d",
								hive.cancelCalls, hive.openOperations)
						}
						hive.queryTime = 0
					})

					// The connection can still be used
					if _, err := db.Exec("INSERT INTO t VALUES (2)"); err != nil {
						t.Error(err)
					}
					hive.read(func() {
						if hive.openSessions != 1 {
							t.Errorf("the connection wasn't reused, %d sessions were opened", hive.openSessions)
						}
					})
				})
			}
		}
	}
}

// The statement could have finished just before
func TestStatementCannotBeCancelled(t *testing.T) {
	hive := &fakeHive{onCancel: func() *hiveserver.TStatus { return errorStatus("unknown operation") }}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	hive.read(func() { hive.queryTime = 3 * time.Second })
	ctx, cancel := endingContext(context.DeadlineExceeded, 100*time.Millisecond)
	defer cancel()
	if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1)"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
	}
	hive.read(func() {
		if hive.cancelCalls != 1 || hive.openOperations != 0 {
			t.Errorf("the statement should be closed anyway, cancelled=%d open=%d", hive.cancelCalls, hive.openOperations)
		}
	})
}

// The driver needs the reply to the statement to be able to cancel it. If it doesn't wait for it, Hive runs a
// statement that failed for the program, and an INSERT writes its rows.
func TestContextEndsWhileCompiling(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			hive := &fakeHive{}
			db := openDB(t, hive.serveDSN(t, transport))
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			hive.read(func() { hive.compileTime, hive.queryTime = 400*time.Millisecond, 3*time.Second })

			ctx, cancel := endingContext(context.DeadlineExceeded, 100*time.Millisecond)
			defer cancel()
			start := time.Now()
			if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1)"); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Errorf("it returned after %s, it should only wait for Hive to compile", elapsed)
			}
			hive.read(func() {
				if hive.cancelCalls != 1 || hive.openOperations != 0 {
					t.Errorf("the statement should be cancelled and closed in the server, cancelled=%d open=%d",
						hive.cancelCalls, hive.openOperations)
				}
			})
		})
	}
}

// connectHTTP is for what can't be tested through database/sql.
func connectHTTP(t *testing.T, hive *fakeHive) *connection {
	t.Helper()
	configuration := newConnectConfiguration()
	configuration.TransportMode = "http"
	conn, err := connect(context.Background(), "127.0.0.1", hive.serveHTTP(t, nil).port(), "NONE", configuration)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.close() })
	return conn
}

func TestContextEndsBeforeTheStatementIsSent(t *testing.T) {
	hive := &fakeHive{}
	cursor := connectHTTP(t, hive).cursor()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cursor.exec(ctx, "INSERT INTO t VALUES (1)")
	if !errors.Is(cursor.error(), context.Canceled) {
		t.Errorf("got error %v, want %v", cursor.error(), context.Canceled)
	}
	hive.read(func() {
		if len(hive.statements) != 0 {
			t.Errorf("nothing should be sent to the server, it got %q", hive.statements)
		}
	})
}

func TestContextEndsAndTheServerDoesNotReply(t *testing.T) {
	hive := &fakeHive{}
	conn := connectHTTP(t, hive)
	conn.gracePeriod = 100 * time.Millisecond
	hive.read(func() { hive.compileTime = 1500 * time.Millisecond })
	ctx, cancel := endingContext(context.DeadlineExceeded, 100*time.Millisecond)
	defer cancel()
	within(t, time.Second, func() {
		cursor := conn.cursor()
		cursor.exec(ctx, "SELECT * FROM t")
		if !errors.Is(cursor.error(), context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", cursor.error(), context.DeadlineExceeded)
		}
	})
}

// In binary mode the only way of not waiting for a reply is closing the socket, so the connection can't be reused.
func TestServerStopsReplying(t *testing.T) {
	for request, expected := range map[string]error{
		"ExecuteStatement":     context.Canceled,
		"GetOperationStatus":   context.Canceled,
		"GetResultSetMetadata": context.Canceled,
		"FetchResults":         context.Canceled,
		"CloseOperation":       nil, // All the rows have been read
	} {
		t.Run(request, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var hangs atomic.Bool
			end := make(chan struct{})
			t.Cleanup(func() { close(end) })
			hive := &fakeHive{onRequest: func(name string) {
				if name == request && hangs.Load() {
					cancel()
					<-end
				}
			}}
			db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			conn.Raw(func(driverConn any) error {
				driverConn.(*sqlConnection).conn.gracePeriod = 100 * time.Millisecond
				return nil
			})
			conn.Close()

			hangs.Store(true)
			within(t, 3*time.Second, func() {
				rows, err := db.QueryContext(ctx, "SELECT * FROM t")
				if err == nil {
					for rows.Next() {
					}
					err = rows.Err()
				}
				if !errors.Is(err, expected) {
					t.Errorf("got error %v, want %v", err, expected)
				}
			})

			hangs.Store(false)
			if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
				t.Errorf("the next statement should use a new connection: %v", err)
			}
		})
	}
}

// endsWhenChecked is a context that ends right after the driver checks that it hasn't ended.
type endsWhenChecked struct {
	context.Context
	cancel context.CancelFunc
}

func (c endsWhenChecked) Err() error {
	defer c.cancel()
	return c.Context.Err()
}

func TestContextEndsWhileClosing(t *testing.T) {
	hive := &fakeHive{}
	cursor := connectHTTP(t, hive).cursor()
	cursor.exec(context.Background(), "SELECT * FROM t")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cursor.close(endsWhenChecked{ctx, cancel})
	hive.read(func() {
		if hive.openOperations != 0 {
			t.Errorf("%d operations were left open in the server", hive.openOperations)
		}
	})
}

func TestContextEndsWhileFetching(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		for _, expected := range []error{context.DeadlineExceeded, context.Canceled} {
			t.Run(transport+"/"+expected.Error(), func(t *testing.T) {
				hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
					time.Sleep(300 * time.Millisecond)
					return intRows(false, 1)
				}}
				db := openDB(t, hive.serveDSN(t, transport))
				if err := db.Ping(); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := endingContext(expected, 100*time.Millisecond)
				defer cancel()
				rows, err := db.QueryContext(ctx, "SELECT * FROM t")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
				}
				if !errors.Is(rows.Err(), expected) {
					t.Errorf("got error %v, want %v", rows.Err(), expected)
				}
			})
		}
	}
}

func TestQueryThatFinishesInTime(t *testing.T) {
	hive := &fakeHive{queryTime: 300 * time.Millisecond}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var id int
	if err := db.QueryRowContext(ctx, "SELECT * FROM t").Scan(&id); err != nil || id != 1 {
		t.Fatalf("got id=%d err=%v", id, err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	hive.read(func() {
		if hive.cancelCalls != 0 || hive.openOperations != 0 {
			t.Errorf("cancelled=%d open=%d, want 0 and 0", hive.cancelCalls, hive.openOperations)
		}
	})
}

func TestQueryThatFailsWithContext(t *testing.T) {
	hive := &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(hiveserver.TOperationState_ERROR_STATE)
		message := "disk quota exceeded"
		resp.ErrorMessage = &message
		return resp
	}}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := db.QueryContext(ctx, "SELECT * FROM t")
	if err == nil || !strings.Contains(err.Error(), "disk quota exceeded") {
		t.Fatalf("expected the error of the query, got: %v", err)
	}
	hive.read(func() {
		if hive.openOperations != 0 {
			t.Errorf("%d operations were left open in the server", hive.openOperations)
		}
	})
}

func TestQueryWithoutDeadlineIsSynchronous(t *testing.T) {
	hive := &fakeHive{}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	rows, err := db.Query("SELECT * FROM t")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	hive.read(func() {
		if hive.asyncCalls != 0 || hive.statusCalls != 0 {
			t.Errorf("async=%d status=%d, want 0 and 0", hive.asyncCalls, hive.statusCalls)
		}
	})
}

func TestInvalidConfigurationReturnsError(t *testing.T) {
	hive := &fakeHive{}
	port := strconv.Itoa(hive.serveBinary(t, "127.0.0.1:0").port())
	for name, params := range map[string]string{
		"auth":      "auth=WRONG",
		"http auth": "auth=WRONG&transport=http",
		"transport": "auth=NONE&transport=wrong",
	} {
		t.Run(name, func(t *testing.T) {
			if err := openDB(t, "hive://127.0.0.1:"+port+"/default?"+params).Ping(); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
	t.Run("host in http mode", func(t *testing.T) {
		db := OpenDB(Config{Host: "my host", Port: 10000, TransportMode: "http"})
		defer db.Close()
		expectError(t, db.Ping(), "invalid character")
	})
	t.Run("metastore auth", func(t *testing.T) {
		p, _ := strconv.Atoi(port)
		if _, err := ConnectToMetastore("127.0.0.1", p, "WRONG", NewMetastoreConnectConfiguration()); err == nil {
			t.Fatal("expected an error")
		}
	})
	t.Run("metastore transport", func(t *testing.T) {
		p, _ := strconv.Atoi(port)
		configuration := NewMetastoreConnectConfiguration()
		configuration.TransportMode = "wrong"
		if _, err := ConnectToMetastore("127.0.0.1", p, "NONE", configuration); err == nil {
			t.Fatal("expected an error")
		}
	})
	t.Run("sasl mechanism", func(t *testing.T) {
		if _, err := NewTSaslTransport(thrift.NewTMemoryBuffer(), "localhost", "WRONG", nil, defaultMaxLength); err == nil {
			t.Fatal("expected an error")
		}
	})
}

// The DSN in the quickstart of the README doesn't have auth.
func TestAuthDefaultsToNone(t *testing.T) {
	listener := (&fakeHive{}).serveHTTP(t, nil)
	if err := openDB(t, strings.Replace(httpDSN(listener), "auth=NONE&", "", 1)).Ping(); err != nil {
		t.Errorf("DSN: %v", err)
	}
	db := OpenDB(Config{Host: "127.0.0.1", Port: listener.port(), Database: "default", TransportMode: "http"})
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Errorf("Config: %v", err)
	}
}

func TestRejectedSessionReturnsError(t *testing.T) {
	hive := &fakeHive{onOpenSession: func(resp *hiveserver.TOpenSessionResp) {
		resp.Status = errorStatus("Connection limit per user reached")
		resp.SessionHandle = nil
	}}
	err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Ping()
	if err == nil || !strings.Contains(err.Error(), "Connection limit per user reached") {
		t.Fatalf("expected the error sent by the server, got: %v", err)
	}
}

// See https://github.com/beltran/gohive/issues/219
func TestFetchWithoutResults(t *testing.T) {
	hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
		return &hiveserver.TFetchResultsResp{Status: okStatus()}
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Error("there shouldn't be any rows")
	}
	if rows.Err() == nil {
		t.Error("a response without results should be reported as an error")
	}
}

func TestMetadataWithoutSchema(t *testing.T) {
	hive := &fakeHive{onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
		return &hiveserver.TGetResultSetMetadataResp{Status: okStatus()}
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() || rows.Err() == nil {
		t.Error("a response without schema should be reported as an error")
	}
}

// In Thrift these fields are optional
func TestIncompleteReplies(t *testing.T) {
	const statement = "INSERT INTO t VALUES (1)"
	exec := func(t *testing.T, hive *fakeHive) error {
		_, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Exec(statement)
		return err
	}
	t.Run("no session", func(t *testing.T) {
		expectError(t, exec(t, &fakeHive{onOpenSession: func(resp *hiveserver.TOpenSessionResp) { resp.SessionHandle = nil }}),
			"didn't return a session")
	})
	t.Run("no operation", func(t *testing.T) {
		expectError(t, exec(t, &fakeHive{onExecute: func(query string, resp *hiveserver.TExecuteStatementResp) {
			if query == statement {
				resp.OperationHandle = nil
			}
		}}), "didn't return an operation")
	})
	t.Run("no state", func(t *testing.T) {
		err := exec(t, &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			return &hiveserver.TGetOperationStatusResp{Status: okStatus()}
		}})
		if err != nil {
			t.Errorf("the server replied that everything is right: %v", err)
		}
	})
	t.Run("the state isn't known", func(t *testing.T) {
		expectError(t, exec(t, &fakeHive{onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			return &hiveserver.TGetOperationStatusResp{Status: errorStatus("invalid operation handle")}
		}}), "invalid operation handle")
	})
}

// --- Errors and rows that were lost ---

func TestErrorIncludesServerMessage(t *testing.T) {
	hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
		if statement != "SELECT * FROM missing" {
			return
		}
		sqlState, code := "42S02", int32(10001)
		resp.Status = errorStatus("Table not found 'missing'")
		resp.Status.SqlState, resp.Status.ErrorCode = &sqlState, &code
		resp.Status.InfoMessages = []string{"*org.apache.hive.service.cli.HiveSQLException"}
		resp.OperationHandle = nil
	}}
	_, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT * FROM missing")
	if err == nil {
		t.Fatal("expected an error")
	}
	// The start is the same as always because the text is the only way of telling the errors apart
	for _, expected := range []string{"Error while executing query: TStatus({StatusCode:ERROR_STATUS InfoMessages:[*org.apache.hive.service.cli.HiveSQLException]",
		"Table not found 'missing'", "42S02", "10001"} {
		if !strings.Contains(err.Error(), expected) {
			t.Errorf("%q is missing in the error: %v", expected, err)
		}
	}
	expectHiveError(t, err, HiveError{Message: "Table not found 'missing'", ErrorCode: 10001, SQLState: "42S02"})
	if text := (HiveError{Message: "It isn't from the driver"}).Error(); text != "It isn't from the driver" {
		t.Errorf("the text is %q", text)
	}
}

// expectHiveError checks the fields of the error.
func expectHiveError(t *testing.T, err error, expected HiveError) {
	t.Helper()
	var got HiveError
	if !errors.As(err, &got) {
		t.Errorf("it isn't a HiveError: %v", err)
	} else if got.text = ""; got != expected {
		t.Errorf("got the fields %+v, want %+v", got, expected)
	}
}

// The rows start with each of the types, because the first column is also used to know how many rows there are.
func TestTypesAndNulls(t *testing.T) {
	nulls := []byte{2} // The second row
	for name, tc := range map[string]struct {
		column   *hiveserver.TColumn
		expected any
	}{
		"binary":   {&hiveserver.TColumn{BinaryVal: &hiveserver.TBinaryColumn{Values: [][]byte{[]byte("ab"), {}}, Nulls: nulls}}, []byte("ab")},
		"tinyint":  {&hiveserver.TColumn{ByteVal: &hiveserver.TByteColumn{Values: []int8{-8, 0}, Nulls: nulls}}, int64(-8)},
		"smallint": {&hiveserver.TColumn{I16Val: &hiveserver.TI16Column{Values: []int16{-16, 0}, Nulls: nulls}}, int64(-16)},
		"int":      {&hiveserver.TColumn{I32Val: &hiveserver.TI32Column{Values: []int32{-32, 0}, Nulls: nulls}}, int64(-32)},
		"bigint":   {&hiveserver.TColumn{I64Val: &hiveserver.TI64Column{Values: []int64{-64, 0}, Nulls: nulls}}, int64(-64)},
		"double":   {&hiveserver.TColumn{DoubleVal: &hiveserver.TDoubleColumn{Values: []float64{0.5, 0}, Nulls: nulls}}, 0.5},
		"boolean":  {&hiveserver.TColumn{BoolVal: &hiveserver.TBoolColumn{Values: []bool{true, false}, Nulls: nulls}}, true},
		"string":   {&hiveserver.TColumn{StringVal: &hiveserver.TStringColumn{Values: []string{"ab", ""}, Nulls: nulls}}, "ab"},
	} {
		t.Run(name, func(t *testing.T) {
			hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
				rows := intRows(false)
				if call == 1 {
					rows.Results.Columns = []*hiveserver.TColumn{tc.column}
				}
				return rows
			}}
			rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT a FROM t")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var got []any
			for rows.Next() {
				var value any
				if err := rows.Scan(&value); err != nil {
					t.Fatal(err)
				}
				got = append(got, value)
			}
			if expected := []any{tc.expected, nil}; rows.Err() != nil || !reflect.DeepEqual(got, expected) {
				t.Errorf("got %#v, want %#v, error: %v", got, expected, rows.Err())
			}
		})
	}
}

func TestUnexpectedColumns(t *testing.T) {
	t.Run("more than in the description", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
			rows := intRows(false, 1)
			rows.Results.Columns = append(rows.Results.Columns, rows.Results.Columns[0])
			return rows
		}}
		var id int
		err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).QueryRow("SELECT id FROM t").Scan(&id)
		expectError(t, err, "the number of columns is 2")
	})
	// This is what's left of a column of a type that Thrift doesn't know. It can be any of them.
	t.Run("unknown type", func(t *testing.T) {
		unknown, known := &hiveserver.TColumn{}, intRows(false, 1).Results.Columns[0]
		_, err := getTotalRows([]*hiveserver.TColumn{unknown, known})
		expectError(t, err, "Unrecognized column type")
		cursor := &cursor{queue: []*hiveserver.TColumn{known, unknown}, totalRows: 1}
		cursor.fetchOneDriver(context.Background(), make([]driver.Value, 2))
		expectError(t, cursor.Err, "Empty column")
	})
}

func TestFetchErrorIsNotRetried(t *testing.T) {
	hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
		switch call {
		case 1:
			return intRows(false, 1)
		case 2:
			return &hiveserver.TFetchResultsResp{Status: errorStatus("lost a block")}
		case 3:
			return intRows(false, 3)
		}
		return intRows(false)
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if rows.Err() == nil || !strings.Contains(rows.Err().Error(), "lost a block") {
		t.Errorf("rows %v were returned without the error, got: %v", got, rows.Err())
	}
}

func TestMetadataErrorIsReported(t *testing.T) {
	hive := &fakeHive{onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
		return &hiveserver.TGetResultSetMetadataResp{Status: errorStatus("invalid operation handle")}
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Error("there shouldn't be any rows")
	}
	if rows.Err() == nil || !strings.Contains(rows.Err().Error(), "invalid operation handle") {
		t.Errorf("expected the error sent by the server, got: %v", rows.Err())
	}
}

func TestEmptyBatchIsNotTheEnd(t *testing.T) {
	hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
		switch call {
		case 1:
			return intRows(true)
		case 2:
			return intRows(true, 1, 2)
		case 3:
			return intRows(true)
		case 4:
			return intRows(true, 3)
		}
		return intRows(false)
	}}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	if rows.Err() != nil || count != 3 {
		t.Errorf("expected 3 rows, got %d, error: %v", count, rows.Err())
	}
}

func stillExecuting() *hiveserver.TFetchResultsResp {
	hasMore := true
	status := &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_STILL_EXECUTING_STATUS}
	return &hiveserver.TFetchResultsResp{Status: status, HasMoreRows: &hasMore}
}

// Impala replies like this, without results, if there aren't rows after FETCH_ROWS_TIMEOUT_MS. That's 10 seconds
// by default, so it happens with any query that takes longer.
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
		rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT id FROM t")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			count++
		}
		if rows.Err() != nil || count != 3 {
			t.Errorf("expected 3 rows, got %d, error: %v", count, rows.Err())
		}
	})
	t.Run("until the context ends", func(t *testing.T) {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp { return stillExecuting() }}
		db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
		ctx, cancel := endingContext(context.DeadlineExceeded, 300*time.Millisecond)
		defer cancel()
		within(t, 2*time.Second, func() {
			var id int
			if err := db.QueryRowContext(ctx, "SELECT id FROM t").Scan(&id); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
			}
		})
	})
}

// Spark says that all the statements have a result set. The one of a CREATE TABLE doesn't have any columns.
func TestResultSetWithoutColumns(t *testing.T) {
	query := func(t *testing.T, results *hiveserver.TRowSet) error {
		hive := &fakeHive{onFetch: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: okStatus(), Results: results}
		}}
		rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("CREATE TABLE t (id INT)")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if rows.Next() {
			t.Error("there shouldn't be any rows")
		}
		return rows.Err()
	}
	t.Run("empty", func(t *testing.T) {
		if err := query(t, &hiveserver.TRowSet{Rows: []*hiveserver.TRow{}, Columns: []*hiveserver.TColumn{}}); err != nil {
			t.Errorf("a statement that doesn't return anything isn't an error: %v", err)
		}
	})
	// Only the format with columns is supported, the rows of the other one can't be lost without an error
	t.Run("with rows", func(t *testing.T) {
		if err := query(t, &hiveserver.TRowSet{Rows: []*hiveserver.TRow{{ColVals: []*hiveserver.TColumnValue{}}}}); err == nil {
			t.Error("there are rows that weren't returned, it should be an error")
		}
	})
}

// The JDBC driver also checks both the reply to the statement and its status.
func TestResultSetIsKnownWhenTheStatementFinishes(t *testing.T) {
	hasResultSet := true
	hive := &fakeHive{
		onExecute: noResultSet,
		onStatus: func(int) *hiveserver.TGetOperationStatusResp {
			status := operationInState(hiveserver.TOperationState_FINISHED_STATE)
			status.HasResultSet = &hasResultSet
			return status
		},
		onFetch: func(call int) *hiveserver.TFetchResultsResp {
			if call == 1 {
				return intRows(false, 1, 2)
			}
			return intRows(false)
		},
	}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("SELECT a FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	if count != 2 || rows.Err() != nil {
		t.Errorf("expected 2 rows, got %d, error: %v", count, rows.Err())
	}
}

func TestQueryWithoutResultSet(t *testing.T) {
	hive := &fakeHive{
		onExecute: noResultSet,
		onFetch: func(int) *hiveserver.TFetchResultsResp {
			return &hiveserver.TFetchResultsResp{Status: errorStatus("The query did not generate a result set!")}
		},
		onMetadata: func() *hiveserver.TGetResultSetMetadataResp {
			return &hiveserver.TGetResultSetMetadataResp{Status: errorStatus("The query did not generate a result set!")}
		},
	}
	rows, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("CREATE TABLE t (id INT)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil || len(columns) != 0 {
		t.Errorf("expected no columns, got %v, error: %v", columns, err)
	}
	if rows.Next() || rows.Err() != nil {
		t.Errorf("expected no rows and no error, got: %v", rows.Err())
	}
}

func TestQueryWithoutResultSetFails(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet, onStatus: func(int) *hiveserver.TGetOperationStatusResp {
		resp := operationInState(hiveserver.TOperationState_ERROR_STATE)
		message := "the table already exists"
		resp.ErrorMessage = &message
		return resp
	}}
	_, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).Query("CREATE TABLE t (id INT)")
	expectError(t, err, "the table already exists")
	hive.read(func() {
		if hive.openOperations != 0 {
			t.Errorf("%d operations were left open in the server", hive.openOperations)
		}
	})
}

// --- database/sql ---

func TestNotSupportedByHive(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	db := hive.openWithoutDatabase(t)
	_, err := db.Begin()
	expectUnsupported(t, err, "transactions")
	hive.read(func() {
		if len(hive.statements) != 0 {
			t.Errorf("nothing should be sent to the server, it got %q", hive.statements)
		}
	})
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Errorf("the connection can still be used: %v", err)
	}
}

// expectUnsupported checks the error of something that can't be done with Hive. It used to be a driver.ErrSkip.
func expectUnsupported(t *testing.T, err error, expected string) {
	t.Helper()
	expectError(t, err, expected)
	if !errors.Is(err, errors.ErrUnsupported) || !errors.Is(err, driver.ErrSkip) || errors.Is(err, driver.ErrBadConn) {
		t.Errorf("it should be an ErrUnsupported and an ErrSkip: %#v", err)
	}
}

func TestRowsAffected(t *testing.T) {
	three, zero, unknown, threeInHandle := int64(3), int64(0), int64(-1), 3.0
	for name, test := range map[string]struct {
		inStatus *int64
		inHandle *float64
		expected int64 // -1 if it should be an error
	}{
		"Hive 4":                      {&three, nil, 3},
		"Hive 4, without any row":     {&zero, nil, 0},
		"Hive 4, it doesn't know":     {&unknown, nil, -1},
		"in the reply to the request": {nil, &threeInHandle, 3},
		"other servers":               {nil, nil, -1},
	} {
		for _, ctx := range []context.Context{context.Background(), t.Context()} { // With the second one it's asynchronous
			hive := &fakeHive{
				onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
					resp.OperationHandle.HasResultSet = false
					resp.OperationHandle.ModifiedRowCount = test.inHandle
				},
				onStatus: func(call int) *hiveserver.TGetOperationStatusResp {
					resp := operationInState(hiveserver.TOperationState_FINISHED_STATE)
					resp.NumModifiedRows = test.inStatus
					return resp
				},
			}
			result, err := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0"))).ExecContext(ctx, "INSERT INTO t SELECT * FROM t2")
			if err != nil {
				t.Fatal(err)
			}
			affected, err := result.RowsAffected()
			if test.expected < 0 {
				expectUnsupported(t, err, "how many rows were affected")
			} else if err != nil || affected != test.expected {
				t.Errorf("%s: got %d rows, error: %v", name, affected, err)
			}
			_, err = result.LastInsertId()
			expectUnsupported(t, err, "ID of the last insert")
		}
	}
}

// Other packages can wrap the driver, for example to trace the statements, and call its methods directly.
func TestDriverWithoutDatabaseSQL(t *testing.T) {
	dsn := binaryDSN((&fakeHive{}).serveBinary(t, "127.0.0.1:0"))
	hiveDriver := openDB(t, dsn).Driver()
	if _, err := hiveDriver.Open("127.0.0.1:10000/default"); err == nil {
		t.Error("expected an error, the DSN isn't valid")
	}
	opened, err := hiveDriver.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	conn := opened.(*sqlConnection)

	rows, err := conn.Query("SELECT id FROM t", nil)
	if err != nil {
		t.Fatal(err)
	}
	row := make([]driver.Value, 1)
	if err := rows.Next(row); err != nil || row[0] != int64(1) {
		t.Errorf("got %v, error: %v", row, err)
	}
	rows.Close()
	if _, err := conn.Exec("INSERT INTO t VALUES (1)", nil); err != nil {
		t.Error(err)
	}

	_, err = conn.Begin()
	expectUnsupported(t, err, "transactions")
}

// --- Connecting ---

func TestConnectHonorsContext(t *testing.T) {
	// This server accepts the connection but never replies.
	listener := newTrackingListener(t, "127.0.0.1:0")
	go func() {
		var conns []net.Conn // They would be closed if they were garbage collected
		for {
			conn, err := listener.Accept()
			if err != nil {
				for _, conn := range conns {
					conn.Close()
				}
				return
			}
			conns = append(conns, conn)
		}
	}()
	address := "127.0.0.1:" + strconv.Itoa(listener.port())
	for name, dsn := range map[string]string{
		"nosasl": "hive://" + address + "/default?auth=NOSASL",
		"sasl":   "hive://" + address + "/default?auth=NONE",
		"http":   "hive://" + address + "/default?auth=NONE&transport=http",
	} {
		t.Run(name, func(t *testing.T) {
			db := openDB(t, dsn)
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			within(t, 3*time.Second, func() {
				if err := db.PingContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("expected the deadline to be exceeded, got: %v", err)
				}
			})
		})
	}
}

func TestConnectWithAnEndedContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	port := (&fakeHive{}).serveBinary(t, "127.0.0.1:0").port()
	// database/sql checks the context before calling the connector
	if _, err := NewConnector(Config{Host: "127.0.0.1", Port: port, Auth: "NOSASL"}).Connect(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("got error %v, want %v", err, context.Canceled)
	}
	if _, err := ConnectToMetastoreContext(ctx, "127.0.0.1", port, "NOSASL", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("metastore: got error %v, want %v", err, context.Canceled)
	}
}

func TestDatabaseIsQuoted(t *testing.T) {
	for database, expected := range map[string]string{
		"default":    "USE `default`",
		"user":       "USE `user`",
		"2024_sales": "USE `2024_sales`",
		"`my-db`":    "USE `my-db`",
		"catalog.db": "USE catalog.db",
		"`cat`.`db`": "USE `cat`.`db`",
		"":           "",
	} {
		t.Run(database, func(t *testing.T) {
			hive := &fakeHive{}
			db := OpenDB(Config{Host: "127.0.0.1", Port: hive.serveBinary(t, "127.0.0.1:0").port(), Auth: "NOSASL", Database: database})
			defer db.Close()
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			hive.read(func() {
				if statements := strings.Join(hive.statements, "; "); statements != expected {
					t.Errorf("got %q, want %q", statements, expected)
				}
			})
		})
	}
}

// There's no need to wait for the reply to the USE, because the session is closed.
func TestContextEndsWhileSelectingTheDatabase(t *testing.T) {
	hive := &fakeHive{compileTime: 1500 * time.Millisecond}
	db := openDB(t, hive.serveDSN(t, "http"))
	ctx, cancel := endingContext(context.DeadlineExceeded, 100*time.Millisecond)
	defer cancel()
	within(t, time.Second, func() {
		if err := db.PingContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
	})
	eventually(t, "the session to be closed", func() (closed bool) {
		hive.read(func() { closed = hive.closedSessions == 1 })
		return
	})
}

// The context passed to connect belongs to the first query, the connection goes
// back to the pool and has to work after that context is done.
func TestConnectionOutlivesConnectContext(t *testing.T) {
	hive := &fakeHive{onExecute: noResultSet}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	db := openDB(t, binaryDSN(listener))
	ctx, cancel := context.WithCancel(context.Background())
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := db.Exec("USE other"); err != nil {
		t.Fatal(err)
	}
	if accepted, _ := listener.counts(); accepted != 1 {
		t.Errorf("the connection wasn't reused, %d were opened", accepted)
	}
}

func TestCloseDoesNotBlockIfServerHangs(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, err := server.Read(buf); err != nil {
				return
			}
		}
	}()
	configuration := newConnectConfiguration()
	transport, err := newBinaryTransport(client, "localhost", "NOSASL", configuration)
	if err != nil {
		t.Fatal(err)
	}
	conn := &connection{
		configuration: configuration,
		sessionHandle: &hiveserver.TSessionHandle{SessionId: fakeIdentifier()},
		client:        hiveserver.NewTCLIServiceClientFactory(transport, thrift.NewTBinaryProtocolFactoryDefault()),
		transport:     transport,
		netConn:       client,
	}
	within(t, 3*time.Second, func() { conn.closeWithTimeout(100 * time.Millisecond) })
}

func TestConcurrentConnectsDoNotRace(t *testing.T) {
	hive := &fakeHive{}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	// There are no credentials so the default ones have to be filled in.
	db, err := sql.Open("hive", "hive://127.0.0.1:"+strconv.Itoa(listener.port())+"/default?auth=NOSASL")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			time.Sleep(20 * time.Millisecond)
		}()
	}
	wg.Wait()
}

func TestHTTPPathAndCredentials(t *testing.T) {
	const username, password = "a user", "p+ss w@rd/%"
	hive := &fakeHive{}
	var mu sync.Mutex
	var path, gotUsername, gotPassword string
	listener := hive.serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		path = r.URL.Path
		gotUsername, gotPassword, _ = r.BasicAuth()
	})
	check := func(t *testing.T, db *sql.DB) {
		t.Helper()
		if err := db.Ping(); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if path != "/gateway/hive one" {
			t.Errorf("wrong path: %q", path)
		}
		if gotUsername != username || gotPassword != password {
			t.Errorf("wrong credentials: %q %q", gotUsername, gotPassword)
		}
	}
	t.Run("dsn", func(t *testing.T) {
		check(t, openDB(t, "hive://a%20user:p+ss%20w%40rd%2F%25@127.0.0.1:"+strconv.Itoa(listener.port())+
			"/default?auth=NONE&transport=http&httpPath=gateway%2Fhive%2520one"))
	})
	t.Run("path with a leading slash", func(t *testing.T) {
		check(t, openDB(t, "hive://a%20user:p+ss%20w%40rd%2F%25@127.0.0.1:"+strconv.Itoa(listener.port())+
			"/default?auth=NONE&transport=http&httpPath=%2Fgateway%2Fhive%2520one"))
	})
	// All of them use basic authentication, except Kerberos
	for _, auth := range []string{"NONE", "LDAP", "CUSTOM", "NOSASL"} {
		t.Run("config "+auth, func(t *testing.T) {
			db := OpenDB(Config{Host: "127.0.0.1", Port: listener.port(), Auth: auth, Username: username, Password: password,
				Database: "default", TransportMode: "http", HTTPPath: "gateway/hive%20one"})
			defer db.Close()
			check(t, db)
		})
	}
	hive.read(func() {
		for _, conf := range hive.sessionConfs {
			if _, ok := conf["httpPath"]; ok {
				t.Error("httpPath shouldn't be sent to Hive as a property")
			}
		}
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
	configuration := newConnectConfiguration()
	configuration.TransportMode = "http"
	conn, err := connect(context.Background(), "127.0.0.1", listener.port(), "NONE", configuration)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	for i := 0; i < 20; i++ {
		cursor := conn.cursor()
		cursor.exec(context.Background(), "SELECT 1")
		cursor.close(context.Background())
	}
	mu.Lock()
	defer mu.Unlock()
	if received != "hive.server2.auth=token" {
		t.Errorf("the cookie should be sent once, got %q", received)
	}
	// If they accumulate each request is slower than the previous one
	if kept := conn.transport.(*thrift.THttpClient).GetHeader("Cookie"); len(kept) > 100 {
		t.Errorf("the connection keeps %d bytes of cookies: %.80s...", len(kept), kept)
	}
}

func TestIPv6Host(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "[::1]:0")
	if err := openDB(t, "hive://[::1]:"+strconv.Itoa(listener.port())+"/default?auth=NOSASL").Ping(); err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"::1", "[::1]"} {
		db := OpenDB(Config{Host: host, Port: listener.port(), Auth: "NOSASL"})
		if err := db.Ping(); err != nil {
			t.Errorf("%s: %v", host, err)
		}
		db.Close()
	}
}

// --- Connections that don't work anymore ---

// The server replies this without executing the statement, so it can be repeated in a new session.
func TestLostSession(t *testing.T) {
	for server, message := range map[string]string{
		"Hive and Spark":        "Invalid SessionHandle: SessionHandle [7a3f3b0e-6b4e-4b6e-9d0c-1f2e3d4c5b6a]",
		"Impala":                "Invalid session id: 8a4c0d2f6b1e3a57:9d2e4f6081a3c5e7",
		"Impala, after a while": "Client session expired due to more than 60s of inactivity (last activity was at: 2026-01-02 03:04:05).",
	} {
		for _, transport := range []string{"binary", "http"} {
			t.Run(server+" "+transport, func(t *testing.T) {
				var lost atomic.Bool
				hive := &fakeHive{onExecute: func(statement string, resp *hiveserver.TExecuteStatementResp) {
					resp.OperationHandle.HasResultSet = false
					if lost.CompareAndSwap(true, false) {
						resp.Status, resp.OperationHandle = errorStatus(message), nil
					}
				}}
				db := openDB(t, hive.serveDSN(t, transport))
				if err := db.Ping(); err != nil {
					t.Fatal(err)
				}

				lost.Store(true)
				if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
					t.Errorf("the statement should be repeated in a new session: %v", err)
				}
				hive.read(func() {
					if hive.openSessions != 2 {
						t.Errorf("%d sessions were opened, want 2", hive.openSessions)
					}
				})

				// The statements of a sql.Conn can't be moved to another session, it could have temporary tables
				conn, err := db.Conn(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				lost.Store(true)
				_, err = conn.ExecContext(context.Background(), "INSERT INTO t VALUES (1)")
				if !errors.Is(err, driver.ErrBadConn) || !strings.Contains(err.Error(), message) {
					t.Errorf("the error should include the one of the server: %v", err)
				}
			})
		}
	}
}

// If the server doesn't reply it isn't known whether it has executed the statement, so it can't be repeated.
func TestServerClosesTheConnectionWhileExecuting(t *testing.T) {
	var closes atomic.Bool
	var requests atomic.Int32
	hive := &fakeHive{onExecute: noResultSet, onRequest: func(name string) {
		if name == "ExecuteStatement" && closes.Load() {
			requests.Add(1)
			runtime.Goexit() // It closes the connection
		}
	}}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	closes.Store(true)
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err == nil {
		t.Error("expected an error, the server didn't reply")
	}
	if requests.Load() != 1 {
		t.Errorf("the statement was sent %d times", requests.Load())
	}
	closes.Store(false)
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Errorf("the next statement should use a new connection: %v", err)
	}
}

// The same with the rest of the requests
func TestServerClosesTheConnection(t *testing.T) {
	exec := func(db *sql.DB) error { _, err := db.Exec("INSERT INTO t VALUES (1)"); return err }
	query := func(db *sql.DB) error {
		var id int
		return db.QueryRow("SELECT id FROM t").Scan(&id)
	}
	for request, run := range map[string]func(db *sql.DB) error{
		"GetInfo":              (*sql.DB).Ping,
		"GetOperationStatus":   exec,
		"GetResultSetMetadata": query,
		"FetchResults":         query,
	} {
		t.Run(request, func(t *testing.T) {
			var closes atomic.Bool
			hive := &fakeHive{onRequest: func(name string) {
				if name == request && closes.Load() {
					runtime.Goexit()
				}
			}}
			db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			closes.Store(true)
			if run(db) == nil {
				t.Error("expected an error, the server didn't reply")
			}
			closes.Store(false)
			if err := exec(db); err != nil {
				t.Errorf("the next statement should use a new connection: %v", err)
			}
		})
	}
}

// The reply to the previous request could still be in the socket. All the next ones would get the wrong reply.
func TestReplyToAnotherRequest(t *testing.T) {
	var wrong atomic.Bool
	hive := &fakeHive{onExecute: noResultSet}
	processor := thrift.WrapProcessor(hive.processor(), func(name string, next thrift.TProcessorFunction) thrift.TProcessorFunction {
		return thrift.WrappedTProcessorFunction{Wrapped: func(ctx context.Context, seqID int32, in, out thrift.TProtocol) (bool, thrift.TException) {
			if wrong.CompareAndSwap(true, false) {
				seqID--
			}
			return next.Process(ctx, seqID, in, out)
		}}
	})
	listener := serveSASL(t, func(conn net.Conn) { replySASL(processor, conn) })
	db := openDB(t, "hive://127.0.0.1:"+strconv.Itoa(listener.port())+"/default")
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	wrong.Store(true)
	_, err := db.Exec("INSERT INTO t VALUES (1)")
	expectError(t, err, "out of order")
	if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Errorf("the next statement should work: %v", err)
	}
	if accepted, _ := listener.counts(); accepted != 2 {
		t.Errorf("the next statement should use a new connection, %d were opened", accepted)
	}
}

func TestServerClosesIdleConnections(t *testing.T) {
	certificate, err := tls.X509KeyPair(generateSelfSignedCert(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, tlsConfig := range map[string]*tls.Config{"plain": nil, "tls": {Certificates: []tls.Certificate{certificate}}} {
		t.Run(name, func(t *testing.T) {
			listener := newTrackingListener(t, "127.0.0.1:0")
			hive := &fakeHive{onExecute: noResultSet}
			config := Config{Host: "127.0.0.1", Port: listener.port(), Auth: "NOSASL"}
			if tlsConfig == nil {
				hive.serve(listener)
			} else {
				hive.serve(tls.NewListener(listener, tlsConfig))
				config.SSLInsecureSkip = true
			}
			db := OpenDB(config)
			defer db.Close()
			db.SetMaxOpenConns(1)
			for i := 0; i < 3; i++ {
				if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
					t.Errorf("the server closed the connection before the statement: %v", err)
				}
				listener.closeConnections()
				time.Sleep(20 * time.Millisecond) // For the client to receive it
			}
		})
	}
}

// Part of the reply is still in the socket after failing to read it. Another request, like the one that closes the
// operation, would read it as its reply. In this case it would wait for more than 30 MB.
func TestReplyThatCannotBeRead(t *testing.T) {
	hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp {
		rows := intRows(true, 7)
		if call == 1 {
			rows.Status = nil // It's mandatory
		}
		return rows
	}}
	db := openDB(t, binaryDSN(hive.serveBinary(t, "127.0.0.1:0")))
	within(t, 3*time.Second, func() {
		var id int
		if err := db.QueryRow("SELECT * FROM t").Scan(&id); err == nil {
			t.Error("expected an error, the reply doesn't have a status")
		}
		if err := db.QueryRow("SELECT * FROM t").Scan(&id); err != nil || id != 7 {
			t.Errorf("the next query should use a new connection, got %d, error: %v", id, err)
		}
	})
}

// After a restart Hive rejects the cookies of the previous process with a 500. The errors of a proxy are temporary.
func TestHTTPErrors(t *testing.T) {
	for code, sessions := range map[int]int{
		http.StatusInternalServerError: 2,
		http.StatusUnauthorized:        2,
		http.StatusGatewayTimeout:      1,
	} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var fails atomic.Bool
			hive := &fakeHive{onExecute: noResultSet}
			db := openDB(t, httpDSN(hive.serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
				if fails.Load() {
					w.WriteHeader(code)
				}
			})))
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			fails.Store(true)
			if err := db.Ping(); err == nil {
				t.Error("expected an error")
			}
			fails.Store(false)
			if _, err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
				t.Error(err)
			}
			hive.read(func() {
				if hive.openSessions != sessions {
					t.Errorf("%d sessions were opened, want %d", hive.openSessions, sessions)
				}
			})
		})
	}
}

// If the reply to a statement is lost there's no handle to cancel it, and it may be running. In http mode the driver has
// to close the session to stop it, in binary mode the server does it when the connection is closed.
func TestLostReplyToStatement(t *testing.T) {
	for name, option := range map[string]string{"timeout": "&httpTimeout=100ms", "proxy": ""} {
		t.Run(name, func(t *testing.T) {
			var fails atomic.Bool
			hive := &fakeHive{onExecute: noResultSet}
			db := openDB(t, httpDSN(hive.serveHTTP(t, func(w http.ResponseWriter, r *http.Request) {
				if fails.Load() {
					w.WriteHeader(http.StatusGatewayTimeout)
				}
			}))+option)
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			if name == "proxy" {
				fails.Store(true)
			} else {
				hive.read(func() { hive.compileTime = 300 * time.Millisecond })
			}
			if _, err := db.Exec("INSERT INTO t VALUES (1)"); err == nil {
				t.Error("expected an error")
			}
			eventually(t, "the session to be closed", func() (closed bool) {
				hive.read(func() { closed = hive.closedSessions == 1 })
				return
			})
		})
	}
}

func TestPing(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		// ping pings twice, the first time it opens the connection
		ping := func(t *testing.T, ctx context.Context, second func() (*hiveserver.TGetInfoResp, error)) (hive *fakeHive, db *sql.DB, err error) {
			var hook atomic.Value
			hive = &fakeHive{onExecute: noResultSet}
			ok := func() (*hiveserver.TGetInfoResp, error) { return infoWithStatus(okStatus()), nil }
			hook.Store(ok)
			hive.onInfo = func() (*hiveserver.TGetInfoResp, error) {
				return hook.Load().(func() (*hiveserver.TGetInfoResp, error))()
			}
			db = openDB(t, hive.serveDSN(t, transport))
			if err := db.Ping(); err != nil {
				t.Fatal(err)
			}
			hook.Store(second)
			err = db.PingContext(ctx)
			hook.Store(ok)
			return
		}
		sessions := func(t *testing.T, hive *fakeHive, db *sql.DB, expected int) {
			t.Helper()
			if err := db.Ping(); err != nil {
				t.Error(err)
			}
			hive.read(func() {
				if hive.openSessions != expected {
					t.Errorf("%d sessions were opened, want %d", hive.openSessions, expected)
				}
			})
		}
		t.Run("lost session "+transport, func(t *testing.T) {
			hive, db, err := ping(t, context.Background(), func() (*hiveserver.TGetInfoResp, error) {
				return infoWithStatus(errorStatus("Invalid SessionHandle: SessionHandle [7a3f3b0e]")), nil
			})
			if err == nil {
				t.Error("expected an error")
			}
			sessions(t, hive, db, 2)
		})
		t.Run("not supported "+transport, func(t *testing.T) {
			hive, db, err := ping(t, context.Background(), func() (*hiveserver.TGetInfoResp, error) {
				return infoWithStatus(errorStatus("Unsupported operation")), nil
			})
			if err != nil {
				t.Errorf("the server replied: %v", err)
			}
			sessions(t, hive, db, 1)
		})
		t.Run("exception "+transport, func(t *testing.T) {
			hive, db, err := ping(t, context.Background(), func() (*hiveserver.TGetInfoResp, error) {
				return nil, errors.New("not implemented")
			})
			if err != nil {
				t.Errorf("the server replied: %v", err)
			}
			sessions(t, hive, db, 1)
		})
		t.Run("no reply "+transport, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			within(t, time.Second, func() {
				_, _, err := ping(t, ctx, func() (*hiveserver.TGetInfoResp, error) {
					time.Sleep(1500 * time.Millisecond)
					return infoWithStatus(okStatus()), nil
				})
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
				}
			})
		})
	}
}

// --- Sizes ---

func TestFetchSize(t *testing.T) {
	hive := &fakeHive{}
	listener := hive.serveBinary(t, "127.0.0.1:0")
	config := Config{Host: "127.0.0.1", Port: listener.port(), Auth: "NOSASL"}
	withFetchSize := config
	withFetchSize.FetchSize = 5000
	for name, tc := range map[string]struct {
		db       *sql.DB
		expected int64
	}{
		"dsn":            {openDB(t, binaryDSN(listener)+"&fetchSize=5000"), 5000},
		"dsn default":    {openDB(t, binaryDSN(listener)), 1000},
		"config":         {OpenDB(withFetchSize), 5000},
		"config default": {OpenDB(config), 1000},
	} {
		t.Run(name, func(t *testing.T) {
			defer tc.db.Close()
			rows, err := tc.db.Query("SELECT * FROM t")
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			hive.read(func() {
				if hive.fetchSize != tc.expected {
					t.Errorf("%d rows were requested, want %d", hive.fetchSize, tc.expected)
				}
			})
		})
	}
}

func TestMaxSize(t *testing.T) {
	const rows = 10000 // About 40 KB
	hive := &fakeHive{onFetch: func(call int) *hiveserver.TFetchResultsResp { return intRows(false, make([]int32, rows)...) }}
	port := hive.serveBinarySASL(t).port()
	dsn := "hive://127.0.0.1:" + strconv.Itoa(port) + "/default?auth=NONE"
	config := func(maxSize uint32) *sql.DB { return OpenDB(Config{Host: "127.0.0.1", Port: port, MaxSize: maxSize}) }
	for name, tc := range map[string]struct {
		db   *sql.DB
		fits bool
	}{
		"dsn too small":    {openDB(t, dsn+"&maxSize=30000"), false},
		"dsn":              {openDB(t, dsn+"&maxSize=50000"), true},
		"dsn default":      {openDB(t, dsn), true},
		"config too small": {config(30000), false},
		"config":           {config(50000), true},
		"config default":   {config(0), true},
	} {
		t.Run(name, func(t *testing.T) {
			defer tc.db.Close()
			// It can be used again after failing
			for i := 0; i < 2; i++ {
				result, err := tc.db.Query("SELECT * FROM t")
				if err != nil {
					t.Fatal(err)
				}
				n := 0
				for ; n < rows && result.Next(); n++ {
				}
				err = result.Err()
				result.Close()
				if tc.fits && (err != nil || n != rows) {
					t.Errorf("read %d rows, error: %v", n, err)
				}
				if !tc.fits && (err == nil || !strings.Contains(err.Error(), "maxSize")) {
					t.Errorf("the error should say how to change the maximum: %v", err)
				}
			}
		})
	}
	t.Run("metastore", func(t *testing.T) {
		// The reply says that it has 20000 bytes
		port := serveSASL(t, func(conn net.Conn) {
			writeSASL(conn, COMPLETE, "")
			binary.Write(conn, binary.BigEndian, uint32(20000))
			io.Copy(io.Discard, conn)
		}).port()
		client, err := ConnectToMetastore("127.0.0.1", port, "NONE", &MetastoreConnectConfiguration{TransportMode: "binary", MaxSize: 10000})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		within(t, 3*time.Second, func() {
			if _, err := client.Client.GetAllDatabases(context.Background()); err == nil || !strings.Contains(err.Error(), "MaxSize") {
				t.Errorf("the error should say how to change the maximum: %v", err)
			}
		})
	})
}

// --- TLS ---

// Thrift accepts old versions unless the configuration says otherwise, and there are servers that need them.
func TestOldTLSVersion(t *testing.T) {
	certificate, err := tls.X509KeyPair(generateSelfSignedCert(t))
	if err != nil {
		t.Fatal(err)
	}
	for transport, auth := range map[string]string{"binary": "NOSASL", "http": "NONE"} {
		t.Run(transport, func(t *testing.T) {
			listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS10})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			handshake := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					handshake <- err
					return
				}
				defer conn.Close()
				handshake <- conn.(*tls.Conn).Handshake()
			}()
			db := OpenDB(Config{Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port, Auth: auth, TransportMode: transport, TLSConfig: &tls.Config{InsecureSkipVerify: true}})
			defer db.Close()
			db.Ping() // The server only does the handshake
			if err := <-handshake; err != nil {
				t.Error(err)
			}
		})
	}
}

func TestUntrustedCertificate(t *testing.T) {
	certificate, err := tls.X509KeyPair(generateSelfSignedCert(t))
	if err != nil {
		t.Fatal(err)
	}
	for transport, auth := range map[string]string{"binary": "NOSASL", "http": "NONE"} {
		t.Run(transport, func(t *testing.T) {
			listener := newTrackingListener(t, "127.0.0.1:0")
			go func() {
				for {
					conn, err := listener.Accept()
					if err != nil {
						return
					}
					go func() {
						defer conn.Close()
						tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{certificate}}).Handshake()
						io.Copy(io.Discard, conn) // Until the client closes it
					}()
				}
			}()
			db := OpenDB(Config{Host: "127.0.0.1", Port: listener.port(), Auth: auth, TransportMode: transport, TLSConfig: &tls.Config{}})
			defer db.Close()
			expectError(t, db.Ping(), "certificate")
			expectClosedSockets(t, listener)
		})
	}
}

func TestTLSConfiguration(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := generateSelfSignedCert(t)
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	for file, content := range map[string][]byte{certFile: certPEM, keyFile: keyPEM} {
		if err := os.WriteFile(file, content, 0600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("certificate and CA", func(t *testing.T) {
		config, err := Config{SSLCertFile: certFile, SSLKeyFile: keyFile, SSLCAFile: certFile}.tlsConfig()
		if err != nil {
			t.Fatal(err)
		}
		if len(config.Certificates) != 1 || config.RootCAs == nil || config.InsecureSkipVerify {
			t.Errorf("the certificate and the CA should be used: %+v", config)
		}
	})
	t.Run("only one of certificate and key", func(t *testing.T) {
		if _, err := (Config{SSLCertFile: certFile}).tlsConfig(); err == nil {
			t.Error("expected an error with the certificate only")
		}
		if _, err := (Config{SSLKeyFile: keyFile}).tlsConfig(); err == nil {
			t.Error("expected an error with the key only")
		}
		if _, err := (&Driver{}).OpenConnector("hive://host/default?sslcert=" + certFile); err == nil {
			t.Error("expected an error with the certificate only in the DSN")
		}
	})
	t.Run("invalid files", func(t *testing.T) {
		missing := filepath.Join(dir, "missing.pem")
		for name, config := range map[string]Config{
			"certificate doesn't exist": {SSLCertFile: missing, SSLKeyFile: keyFile},
			"CA doesn't exist":          {SSLCAFile: missing},
			"CA isn't a certificate":    {SSLCAFile: keyFile},
		} {
			// If they were ignored it would connect without checking the certificate of the server
			listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
			config.Host, config.Port, config.Auth = "127.0.0.1", listener.port(), "NOSASL"
			db := OpenDB(config)
			defer db.Close()
			if err := db.Ping(); err == nil {
				t.Errorf("%s: expected an error", name)
			}
			if accepted, _ := listener.counts(); accepted != 0 {
				t.Errorf("%s: it shouldn't connect", name)
			}
		}
	})
	t.Run("own config", func(t *testing.T) {
		own := &tls.Config{}
		if config, err := (Config{TLSConfig: own, SSLCertFile: certFile}).tlsConfig(); err != nil || config != own {
			t.Errorf("TLSConfig should have preference, got %v, error: %v", config, err)
		}
	})
	t.Run("no TLS", func(t *testing.T) {
		if config, err := (Config{}).tlsConfig(); err != nil || config != nil {
			t.Errorf("TLS shouldn't be used, got %v, error: %v", config, err)
		}
	})
}

// --- SASL ---

// serveSASL reads the first messages of each client and calls reply.
func serveSASL(t *testing.T, reply func(conn net.Conn)) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				readSASL(conn)
				readSASL(conn)
				reply(conn)
			}()
		}
	}()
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
	transport, err := NewTSaslTransport(socket, "default", mechanism, configuration, defaultMaxLength)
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
	digest := func(t *testing.T, respond func(rspauth string) string) error {
		return openSASL(t, "DIGEST-MD5", func(conn net.Conn) {
			writeSASL(conn, OK, digestChallenge)
			writeSASL(conn, COMPLETE, "rspauth="+respond(digestResponse(readSASL(conn))))
		})
	}
	t.Run("DIGEST-MD5", func(t *testing.T) {
		if err := digest(t, func(rspauth string) string { return rspauth }); err != nil {
			t.Errorf("the credentials were right: %v", err)
		}
	})
	t.Run("DIGEST-MD5 with a server that doesn't know the password", func(t *testing.T) {
		expectError(t, digest(t, func(string) string { return "wrong" }), "authenticate failed")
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
		replySASL(hive.processor(), conn)
	})
	var id int
	db := openDB(t, "hive://user:secret@127.0.0.1:"+strconv.Itoa(listener.port())+"/default?auth=DIGEST-MD5")
	if err := db.QueryRow("SELECT id FROM t").Scan(&id); err != nil || id != 1 {
		t.Errorf("got %d, error: %v", id, err)
	}
}

// The defaults have always been written to the configuration, which can be shared by several goroutines.
func TestMetastoreFillsCredentials(t *testing.T) {
	port := serveSASL(t, func(conn net.Conn) { writeSASL(conn, COMPLETE, "") }).port()
	configuration := NewMetastoreConnectConfiguration()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client, err := ConnectToMetastore("127.0.0.1", port, "NONE", configuration)
			if err != nil {
				t.Error(err)
				return
			}
			client.Close()
		}()
	}
	within(t, 5*time.Second, wg.Wait)
	if configuration.Username == "" || configuration.Password != "x" {
		t.Errorf("the configuration should have the default credentials: %q %q", configuration.Username, configuration.Password)
	}
}

// --- Metastore ---

// slowMetastore takes some time to reply. Only this method is implemented, any other panics.
type slowMetastore struct {
	hive_metastore.ThriftHiveMetastore
	delay time.Duration
}

func (m *slowMetastore) GetAllDatabases(ctx context.Context) ([]string, error) {
	time.Sleep(m.delay)
	return []string{"default"}, nil
}

func TestMetastoreHonorsContext(t *testing.T) {
	// connectTo returns a client that waits for gracePeriod after a context ends
	connectTo := func(t *testing.T, delay, gracePeriod time.Duration) (*trackingListener, *HiveMetastoreClient) {
		processor := hive_metastore.NewThriftHiveMetastoreProcessor(&slowMetastore{delay: delay})
		listener := serveSASL(t, func(conn net.Conn) { replySASL(processor, conn) })
		client, err := ConnectToMetastore("127.0.0.1", listener.port(), "NONE", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		client.Client.Client_().(*metastoreCaller).conn.gracePeriod = gracePeriod
		return listener, client
	}
	closed := func(t *testing.T, listener *trackingListener) {
		t.Helper()
		eventually(t, "the connection to be closed", func() bool {
			_, open := listener.counts()
			return open == 0
		})
	}

	t.Run("the server doesn't reply while connecting", func(t *testing.T) {
		listener := serveSASL(t, func(conn net.Conn) { io.Copy(io.Discard, conn) })
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		within(t, 3*time.Second, func() {
			client, err := ConnectToMetastoreContext(ctx, "127.0.0.1", listener.port(), "NONE", nil)
			if client != nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got client %v and error %v, want %v", client, err, context.DeadlineExceeded)
			}
		})
		closed(t, listener)
	})
	t.Run("the server rejects the client", func(t *testing.T) {
		listener := serveSASL(t, func(conn net.Conn) {
			writeSASL(conn, BAD, "wrong password")
			io.Copy(io.Discard, conn)
		})
		if _, err := ConnectToMetastore("127.0.0.1", listener.port(), "NONE", nil); err == nil {
			t.Error("expected an error")
		}
		closed(t, listener)
	})
	t.Run("the server doesn't reply to a request", func(t *testing.T) {
		listener, client := connectTo(t, time.Second, 100*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		within(t, 3*time.Second, func() {
			if _, err := client.Client.GetAllDatabases(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
			}
			if _, err := client.Client.GetAllDatabases(context.Background()); err == nil {
				t.Error("the connection should be closed, the reply could be the one of the previous request")
			}
		})
		closed(t, listener)
	})
	// Contexts were ignored before, so there can be programs that use one that has ended
	t.Run("the server replies after the context ends", func(t *testing.T) {
		_, client := connectTo(t, 200*time.Millisecond, closeSessionTimeout)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for i := 0; i < 2; i++ {
			databases, err := client.Client.GetAllDatabases(ctx)
			if err != nil || len(databases) != 1 {
				t.Errorf("got %v, error: %v", databases, err)
			}
		}
	})
	t.Run("the server can't be reached", func(t *testing.T) {
		listener := newTrackingListener(t, "127.0.0.1:0")
		listener.Close()
		_, err := ConnectToMetastore("127.0.0.1", listener.port(), "NONE", nil)
		var exception thrift.TTransportException
		if !errors.As(err, &exception) || exception.TypeId() != thrift.NOT_OPEN || !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("the error should be like the one of thrift: %v", err)
		}
	})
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

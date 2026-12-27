package gohive

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hiveserver"
)

// fakeHive is an in-process HiveServer2. It lets the tests check what the driver
// sends to the server, and how it reacts to responses that are hard to get from
// a real Hive, without needing any external service.
type fakeHive struct {
	// Only the methods used by the driver are implemented, any other panics.
	hiveserver.TCLIService

	mu             sync.Mutex
	openSessions   int
	closedSessions int
	openOperations int
	statements     []string
	sessionConfs   []map[string]string
	statusCalls    int
	metadataCalls  int
	fetchCalls     int
	logCalls       int
	cancelCalls    int

	// Called with the name of each request in binary mode, before processing it.
	onRequest func(name string)
	// Hooks to change the default behavior. They can be nil.
	onOpenSession func(*hiveserver.TOpenSessionResp)
	onExecute     func(statement string, resp *hiveserver.TExecuteStatementResp)
	onStatus      func(call int) *hiveserver.TGetOperationStatusResp
	onFetch       func(call int) *hiveserver.TFetchResultsResp
	onMetadata    func() *hiveserver.TGetResultSetMetadataResp
	onLogs        func(call int, maxRows int64) *hiveserver.TFetchResultsResp
	// The status of the replies when cancelling or closing something
	onCancel       func() *hiveserver.TStatus
	onClose        func() *hiveserver.TStatus
	onCloseSession func() *hiveserver.TStatus
}

func statusFrom(hook func() *hiveserver.TStatus) *hiveserver.TStatus {
	if hook == nil {
		return okStatus()
	}
	return hook()
}

func logLines(lines ...string) *hiveserver.TFetchResultsResp {
	return &hiveserver.TFetchResultsResp{Status: okStatus(), Results: &hiveserver.TRowSet{
		Rows:    []*hiveserver.TRow{},
		Columns: []*hiveserver.TColumn{{StringVal: &hiveserver.TStringColumn{Values: lines, Nulls: []byte{}}}},
	}}
}

func okStatus() *hiveserver.TStatus {
	return &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_SUCCESS_STATUS}
}

func errorStatus(message string) *hiveserver.TStatus {
	return &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_ERROR_STATUS, ErrorMessage: &message}
}

// fullErrorStatus is what Hive sends when a statement fails
func fullErrorStatus(message, sqlState string, errorCode int32) *hiveserver.TStatus {
	status := errorStatus(message)
	status.SqlState, status.ErrorCode = &sqlState, &errorCode
	return status
}

func fakeIdentifier() *hiveserver.THandleIdentifier {
	return &hiveserver.THandleIdentifier{GUID: []byte("0123456789abcdef"), Secret: []byte("0123456789abcdef")}
}

func noResultSet(statement string, resp *hiveserver.TExecuteStatementResp) {
	resp.OperationHandle.HasResultSet = false
}

func fetchError(message string) *hiveserver.TFetchResultsResp {
	return &hiveserver.TFetchResultsResp{Status: errorStatus(message)}
}

func intRows(hasMore bool, values ...int32) *hiveserver.TFetchResultsResp {
	return &hiveserver.TFetchResultsResp{
		Status:      okStatus(),
		HasMoreRows: &hasMore,
		Results: &hiveserver.TRowSet{
			Rows:    []*hiveserver.TRow{},
			Columns: []*hiveserver.TColumn{{I32Val: &hiveserver.TI32Column{Values: values, Nulls: []byte{0}}}},
		},
	}
}

func (f *fakeHive) OpenSession(ctx context.Context, req *hiveserver.TOpenSessionReq) (*hiveserver.TOpenSessionResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessionConfs = append(f.sessionConfs, req.Configuration)
	resp := &hiveserver.TOpenSessionResp{
		Status:                okStatus(),
		ServerProtocolVersion: hiveserver.TProtocolVersion_HIVE_CLI_SERVICE_PROTOCOL_V6,
		SessionHandle:         &hiveserver.TSessionHandle{SessionId: fakeIdentifier()},
	}
	if f.onOpenSession != nil {
		f.onOpenSession(resp)
	}
	if resp.SessionHandle != nil {
		f.openSessions++
	}
	return resp, nil
}

func (f *fakeHive) CloseSession(ctx context.Context, req *hiveserver.TCloseSessionReq) (*hiveserver.TCloseSessionResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closedSessions++
	return &hiveserver.TCloseSessionResp{Status: statusFrom(f.onCloseSession)}, nil
}

func (f *fakeHive) ExecuteStatement(ctx context.Context, req *hiveserver.TExecuteStatementReq) (*hiveserver.TExecuteStatementResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statements = append(f.statements, req.Statement)
	resp := &hiveserver.TExecuteStatementResp{
		Status: okStatus(),
		OperationHandle: &hiveserver.TOperationHandle{
			OperationId:   fakeIdentifier(),
			OperationType: hiveserver.TOperationType_EXECUTE_STATEMENT,
			HasResultSet:  true,
		},
	}
	if f.onExecute != nil {
		f.onExecute(req.Statement, resp)
	}
	if resp.OperationHandle != nil {
		f.openOperations++
	}
	return resp, nil
}

func (f *fakeHive) GetOperationStatus(ctx context.Context, req *hiveserver.TGetOperationStatusReq) (*hiveserver.TGetOperationStatusResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statusCalls++
	if f.onStatus != nil {
		return f.onStatus(f.statusCalls), nil
	}
	return operationInState(hiveserver.TOperationState_FINISHED_STATE), nil
}

func operationInState(state hiveserver.TOperationState) *hiveserver.TGetOperationStatusResp {
	return &hiveserver.TGetOperationStatusResp{Status: okStatus(), OperationState: &state}
}

func (f *fakeHive) CloseOperation(ctx context.Context, req *hiveserver.TCloseOperationReq) (*hiveserver.TCloseOperationResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openOperations--
	return &hiveserver.TCloseOperationResp{Status: statusFrom(f.onClose)}, nil
}

func (f *fakeHive) CancelOperation(ctx context.Context, req *hiveserver.TCancelOperationReq) (*hiveserver.TCancelOperationResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls++
	return &hiveserver.TCancelOperationResp{Status: statusFrom(f.onCancel)}, nil
}

func (f *fakeHive) GetResultSetMetadata(ctx context.Context, req *hiveserver.TGetResultSetMetadataReq) (*hiveserver.TGetResultSetMetadataResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.metadataCalls++
	if f.onMetadata != nil {
		return f.onMetadata(), nil
	}
	return &hiveserver.TGetResultSetMetadataResp{
		Status: okStatus(),
		Schema: &hiveserver.TTableSchema{Columns: []*hiveserver.TColumnDesc{{
			ColumnName: "id",
			Position:   1,
			TypeDesc: &hiveserver.TTypeDesc{Types: []*hiveserver.TTypeEntry{{
				PrimitiveEntry: &hiveserver.TPrimitiveTypeEntry{Type: hiveserver.TTypeId_INT_TYPE},
			}}},
		}}},
	}, nil
}

func (f *fakeHive) FetchResults(ctx context.Context, req *hiveserver.TFetchResultsReq) (*hiveserver.TFetchResultsResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.FetchType == 1 {
		f.logCalls++
		if f.onLogs != nil {
			return f.onLogs(f.logCalls, req.MaxRows), nil
		}
		return logLines(), nil
	}
	f.fetchCalls++
	if f.onFetch != nil {
		return f.onFetch(f.fetchCalls), nil
	}
	if req.MaxRows == 0 {
		return intRows(false), nil
	}
	if f.fetchCalls == 1 {
		return intRows(false, 1, 2), nil
	}
	return intRows(false), nil
}

// read runs fn while holding the lock, to look at the counters safely.
func (f *fakeHive) read(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// trackingListener keeps count of the connections the clients keep open.
type trackingListener struct {
	net.Listener
	transport string
	auth      string
	mu        sync.Mutex
	accepted  int
	open      int
}

type trackedConn struct {
	net.Conn
	once     sync.Once
	listener *trackingListener
}

func (l *trackingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.accepted++
	l.open++
	return &trackedConn{Conn: conn, listener: l}, nil
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.listener.mu.Lock()
		defer c.listener.mu.Unlock()
		c.listener.open--
	})
	return c.Conn.Close()
}

func (l *trackingListener) counts() (accepted, open int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.accepted, l.open
}

func newTrackingListener(t *testing.T, address string) *trackingListener {
	t.Helper()
	inner, err := net.Listen("tcp", address)
	if err != nil {
		t.Skipf("can't listen on %s: %v", address, err)
	}
	t.Cleanup(func() { inner.Close() })
	return &trackingListener{Listener: inner, transport: "binary", auth: "NOSASL"}
}

func (l *trackingListener) port() int {
	return l.Addr().(*net.TCPAddr).Port
}

// serveBinary serves NOSASL connections in binary mode.
func (f *fakeHive) serveBinary(t *testing.T, address string) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, address)
	listener.serve(func(conn net.Conn) {
		f.reply(thrift.NewTBufferedTransport(thrift.NewTSocketFromConnConf(conn, nil), 4096))
	})
	return listener
}

// serve calls reply with each connection, and closes it afterwards.
func (l *trackingListener) serve(reply func(conn net.Conn)) {
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reply(conn)
			}()
		}
	}()
}

// reply replies to the requests until the client closes the connection.
func (f *fakeHive) reply(transport thrift.TTransport) {
	processor := thrift.WrapProcessor(hiveserver.NewTCLIServiceProcessor(f), func(name string, next thrift.TProcessorFunction) thrift.TProcessorFunction {
		return thrift.WrappedTProcessorFunction{Wrapped: func(ctx context.Context, seqID int32, in, out thrift.TProtocol) (bool, thrift.TException) {
			if f.onRequest != nil {
				f.onRequest(name)
			}
			return next.Process(ctx, seqID, in, out)
		}}
	})
	protocol := thrift.NewTBinaryProtocolConf(transport, nil)
	for {
		if ok, err := processor.Process(context.Background(), protocol, protocol); !ok || err != nil {
			return
		}
	}
}

// replySASL ends the negotiation of a client and replies to its requests.
func (f *fakeHive) replySASL(conn net.Conn) {
	writeSASL(conn, COMPLETE, "")
	f.reply(thrift.NewTFramedTransportConf(thrift.NewTSocketFromConnConf(conn, nil), nil))
}

// serveHTTP serves HTTP mode. inspect, if set, is called with every request.
func (f *fakeHive) serveHTTP(t *testing.T, inspect http.HandlerFunc) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
	listener.transport, listener.auth = "http", "NONE"
	handler := thrift.NewThriftHandlerFunc(hiveserver.NewTCLIServiceProcessor(f),
		thrift.NewTBinaryProtocolFactoryConf(nil), thrift.NewTBinaryProtocolFactoryConf(nil))
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if inspect != nil {
			inspect(w, r)
		}
		handler(w, r)
	}))
	server.Listener.Close()
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return listener
}

// eventually waits for something that the server side only sees after a while.
func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// within fails the test, instead of blocking it, if fn doesn't return in time.
func within(t *testing.T, timeout time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("it didn't return after %s", timeout)
	}
}

// connect opens a connection to the server.
func (l *trackingListener) connect(t *testing.T, configuration *ConnectConfiguration) *Connection {
	t.Helper()
	conn, err := Connect("127.0.0.1", l.port(), l.auth, configuration)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

// cursor returns a cursor of a new connection that polls quickly.
func (l *trackingListener) cursor(t *testing.T) *Cursor {
	t.Helper()
	return l.connect(t, l.configuration()).Cursor()
}

func (l *trackingListener) configuration() *ConnectConfiguration {
	configuration := NewConnectConfiguration()
	configuration.PollIntervalInMillis = 1
	configuration.TransportMode = l.transport
	return configuration
}

// execute returns a cursor of a new connection after running a statement.
func (l *trackingListener) execute(t *testing.T, statement string) *Cursor {
	t.Helper()
	cursor := l.cursor(t)
	cursor.Exec(context.Background(), statement)
	if cursor.Err != nil {
		t.Fatal(cursor.Err)
	}
	return cursor
}

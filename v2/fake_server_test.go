package gohive

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/v2/hiveserver"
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
	fetchSize      int64 // The one of the last request
	asyncCalls     int
	cancelCalls    int
	infoCalls      int
	settings       []map[string]string // The ones of each statement
	serverTimeouts []int64             // The ones of each statement
	logCalls       int

	// How long the queries take. Like in Hive, a request that isn't async waits for the query.
	queryTime time.Duration
	// How long the statements take to compile. Hive doesn't reply until then, not even if the request is async.
	compileTime time.Duration
	started     time.Time

	// Called with the name of each request in binary mode, before processing it. It can block.
	onRequest func(name string)
	// Hooks to change the default behavior. They can be nil.
	onOpenSession func(*hiveserver.TOpenSessionResp)
	onInfo        func() (*hiveserver.TGetInfoResp, error)
	onExecute     func(statement string, resp *hiveserver.TExecuteStatementResp)
	onStatus      func(call int) *hiveserver.TGetOperationStatusResp
	onFetch       func(call int) *hiveserver.TFetchResultsResp
	onQueryID     func() (*hiveserver.TGetQueryIdResp, error)
	onLogs        func(call int) *hiveserver.TFetchResultsResp
	onMetadata    func() *hiveserver.TGetResultSetMetadataResp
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

func okStatus() *hiveserver.TStatus {
	return &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_SUCCESS_STATUS}
}

func errorStatus(message string) *hiveserver.TStatus {
	return &hiveserver.TStatus{StatusCode: hiveserver.TStatusCode_ERROR_STATUS, ErrorMessage: &message}
}

func fakeIdentifier() *hiveserver.THandleIdentifier {
	return &hiveserver.THandleIdentifier{GUID: []byte("0123456789abcdef"), Secret: []byte("0123456789abcdef")}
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

func (f *fakeHive) GetInfo(ctx context.Context, req *hiveserver.TGetInfoReq) (*hiveserver.TGetInfoResp, error) {
	f.read(func() { f.infoCalls++ })
	if f.onInfo != nil {
		return f.onInfo()
	}
	return infoWithStatus(okStatus()), nil
}

func (f *fakeHive) GetQueryId(ctx context.Context, req *hiveserver.TGetQueryIdReq) (*hiveserver.TGetQueryIdResp, error) {
	if f.onQueryID != nil {
		return f.onQueryID()
	}
	return &hiveserver.TGetQueryIdResp{QueryId: "hive_1"}, nil
}

func infoWithStatus(status *hiveserver.TStatus) *hiveserver.TGetInfoResp {
	name := "Fake Hive"
	return &hiveserver.TGetInfoResp{Status: status, InfoValue: &hiveserver.TGetInfoValue{StringValue: &name}}
}

func (f *fakeHive) ExecuteStatement(ctx context.Context, req *hiveserver.TExecuteStatementReq) (*hiveserver.TExecuteStatementResp, error) {
	var wait time.Duration
	f.read(func() {
		wait = f.compileTime
		if !req.RunAsync {
			wait += f.queryTime
		}
	})
	time.Sleep(wait)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = time.Now()
	if req.RunAsync {
		f.asyncCalls++
	}
	f.statements = append(f.statements, req.Statement)
	f.settings = append(f.settings, req.ConfOverlay)
	f.serverTimeouts = append(f.serverTimeouts, req.QueryTimeout)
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
	if f.asyncCalls > 0 && time.Since(f.started) < f.queryTime {
		return operationInState(hiveserver.TOperationState_RUNNING_STATE), nil
	}
	return operationInState(hiveserver.TOperationState_FINISHED_STATE), nil
}

func operationInState(state hiveserver.TOperationState) *hiveserver.TGetOperationStatusResp {
	return &hiveserver.TGetOperationStatusResp{Status: okStatus(), OperationState: &state}
}

func (f *fakeHive) CancelOperation(ctx context.Context, req *hiveserver.TCancelOperationReq) (*hiveserver.TCancelOperationResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls++
	return &hiveserver.TCancelOperationResp{Status: statusFrom(f.onCancel)}, nil
}

func (f *fakeHive) CloseOperation(ctx context.Context, req *hiveserver.TCloseOperationReq) (*hiveserver.TCloseOperationResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openOperations--
	return &hiveserver.TCloseOperationResp{Status: statusFrom(f.onClose)}, nil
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
	if req.FetchType == 1 && f.onLogs != nil {
		f.logCalls++
		return f.onLogs(f.logCalls), nil
	}
	f.fetchCalls++
	f.fetchSize = req.MaxRows
	if f.onFetch != nil {
		return f.onFetch(f.fetchCalls), nil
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
	mu       sync.Mutex
	accepted int
	open     int
	conns    []net.Conn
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
	tracked := &trackedConn{Conn: conn, listener: l}
	l.conns = append(l.conns, tracked)
	return tracked, nil
}

// closeConnections closes the ones that have been accepted, like a server that restarts.
func (l *trackingListener) closeConnections() {
	l.mu.Lock()
	conns := l.conns
	l.conns = nil
	l.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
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
	return &trackingListener{Listener: inner}
}

func (l *trackingListener) port() int {
	return l.Addr().(*net.TCPAddr).Port
}

// serveBinary serves NOSASL connections in binary mode.
func (f *fakeHive) serveBinary(t *testing.T, address string) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, address)
	f.serve(listener)
	return listener
}

func (f *fakeHive) serve(listener net.Listener) {
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reply(f.processor(), thrift.NewTBufferedTransport(thrift.NewTSocketFromConnConf(conn, nil), 4096))
			}()
		}
	}()
}

// serveBinarySASL serves connections in binary mode with auth=NONE.
func (f *fakeHive) serveBinarySASL(t *testing.T) *trackingListener {
	t.Helper()
	return serveSASL(t, func(conn net.Conn) { replySASL(f.processor(), conn) })
}

func (f *fakeHive) processor() thrift.TProcessor {
	return thrift.WrapProcessor(hiveserver.NewTCLIServiceProcessor(f), f.beforeRequest)
}

// replySASL ends the negotiation of a client that uses PLAIN and replies to its requests.
func replySASL(processor thrift.TProcessor, conn net.Conn) {
	writeSASL(conn, COMPLETE, "")
	reply(processor, thrift.NewTFramedTransportConf(thrift.NewTSocketFromConnConf(conn, nil), nil))
}

// reply replies to the requests until the client closes the connection.
func reply(processor thrift.TProcessor, transport thrift.TTransport) {
	protocol := thrift.NewTBinaryProtocolConf(transport, nil)
	for {
		// It isn't ok if the request can't be read. If the method returned an error it has been sent to the client.
		if ok, _ := processor.Process(context.Background(), protocol, protocol); !ok {
			return
		}
	}
}

func (f *fakeHive) beforeRequest(name string, next thrift.TProcessorFunction) thrift.TProcessorFunction {
	return thrift.WrappedTProcessorFunction{Wrapped: func(ctx context.Context, seqID int32, in, out thrift.TProtocol) (bool, thrift.TException) {
		if f.onRequest != nil {
			f.onRequest(name)
		}
		return next.Process(ctx, seqID, in, out)
	}}
}

// serveHTTP serves HTTP mode. inspect, if set, is called with every request.
func (f *fakeHive) serveHTTP(t *testing.T, inspect http.HandlerFunc) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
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

func binaryDSN(listener *trackingListener) string {
	return "hive://user:pass@127.0.0.1:" + strconv.Itoa(listener.port()) + "/default?auth=NOSASL"
}

func httpDSN(listener *trackingListener) string {
	return "hive://user:pass@127.0.0.1:" + strconv.Itoa(listener.port()) + "/default?auth=NONE&transport=http"
}

// serveDSN starts the server in a transport mode, and returns the DSN to connect to it.
func (f *fakeHive) serveDSN(t *testing.T, transport string) string {
	t.Helper()
	if transport == "http" {
		return httpDSN(f.serveHTTP(t, nil))
	}
	return binaryDSN(f.serveBinary(t, "127.0.0.1:0"))
}

// endingContext returns a context that ends after a while with the given error.
func endingContext(err error, after time.Duration) (context.Context, context.CancelFunc) {
	if err == context.DeadlineExceeded {
		return context.WithTimeout(context.Background(), after)
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(after, cancel)
	return ctx, cancel
}

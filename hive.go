package gohive

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os/user"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hiveserver"
	"github.com/beltran/gosasl"
	"github.com/go-zookeeper/zk"
	"github.com/pkg/errors"
	"golang.org/x/net/publicsuffix"
)

const DEFAULT_FETCH_SIZE int64 = 1000
const ZOOKEEPER_DEFAULT_NAMESPACE = "hiveserver2"
const DEFAULT_MAX_LENGTH = 16384000

// DialContextFunc opens the connection with Hive. If the configuration has a TLSConfig, TLS is started in
// that connection unless it already uses it, that is, unless it's a *tls.Conn or a type that embeds it.
type DialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Connection holds the information for getting a cursor to hive.
// It can be used by several goroutines if each one has its own cursor.
type Connection struct {
	host                string
	port                int
	username            string
	database            string
	auth                string
	kerberosServiceName string
	password            string
	sessionHandle       *hiveserver.TSessionHandle
	client              *hiveserver.TCLIServiceClient
	configuration       *ConnectConfiguration
	transport           thrift.TTransport
	httpClient          *http.Client // Only in http mode
}

// ConnectConfiguration is the configuration for the connection
// The fields have to be filled manually but not all of them are required
// Depends on the auth and kind of connection.
type ConnectConfiguration struct {
	Username             string
	Principal            string
	Password             string
	Service              string
	HiveConfiguration    map[string]string
	PollIntervalInMillis int
	FetchSize            int64
	TransportMode        string
	HTTPPath             string
	TLSConfig            *tls.Config
	ZookeeperNamespace   string
	Database             string
	ConnectTimeout       time.Duration
	SocketTimeout        time.Duration
	HttpTimeout          time.Duration
	DialContext          DialContextFunc
	DisableKeepAlives    bool
	// Maximum length of the data in bytes. Used for SASL.
	MaxSize uint32
}

// NewConnectConfiguration returns a connect configuration, all with empty fields
func NewConnectConfiguration() *ConnectConfiguration {
	return &ConnectConfiguration{
		Username:             "",
		Password:             "",
		Service:              "",
		HiveConfiguration:    nil,
		PollIntervalInMillis: 200,
		FetchSize:            DEFAULT_FETCH_SIZE,
		TransportMode:        "binary",
		HTTPPath:             "cliservice",
		TLSConfig:            nil,
		ZookeeperNamespace:   ZOOKEEPER_DEFAULT_NAMESPACE,
		MaxSize:              DEFAULT_MAX_LENGTH,
	}
}

// HiveError represents an error surfaced from Hive. We attach the specific Error code along with the usual message.
type HiveError struct {
	error

	// Simple error message, without the full stack trace. Surfaced from Thrift.
	Message string
	// See https://github.com/apache/hive/blob/master/common/src/java/org/apache/hadoop/hive/ql/ErrorMsg.java for info about error codes
	ErrorCode int
}

// newStatusError returns the error for a response with an unsuccessful status
func newStatusError(message string, status *hiveserver.TStatus) error {
	status = safeStatus(status)
	return HiveError{
		error:     errors.New(message + ": " + statusString(status)),
		Message:   status.GetErrorMessage(),
		ErrorCode: int(status.GetErrorCode()),
	}
}

// statusString is like TStatus.String, but with the values of the optional fields instead of their addresses
func statusString(status *hiveserver.TStatus) string {
	return fmt.Sprintf("TStatus({StatusCode:%s InfoMessages:%v SqlState:%s ErrorCode:%d ErrorMessage:%s})",
		status.StatusCode, status.InfoMessages, status.GetSqlState(), status.GetErrorCode(), status.GetErrorMessage())
}

// contextError is the error when a context is done, errors.Is can be used to find out why
type contextError struct {
	message string
	cause   error
}

func (e contextError) Error() string {
	return e.message
}

func (e contextError) Unwrap() error {
	return e.cause
}

// Connect to zookeper to get hive hosts and then connect to hive.
// hosts is in format host1:port1,host2:port2,host3:port3 (zookeeper hosts).
func ConnectZookeeper(hosts string, auth string,
	configuration *ConnectConfiguration) (conn *Connection, err error) {
	if configuration == nil {
		configuration = NewConnectConfiguration()
	}
	namespace := configuration.ZookeeperNamespace
	if namespace == "" {
		namespace = ZOOKEEPER_DEFAULT_NAMESPACE
	}

	// consider host as zookeeper quorum
	zkHosts := strings.Split(hosts, ",")
	zkConn, _, err := zk.Connect(zkHosts, time.Second)
	if err != nil {
		return nil, err
	}
	defer zkConn.Close()

	hsInfos, _, err := zkConn.Children("/" + namespace)
	if err != nil {
		return nil, err
	}
	if len(hsInfos) > 0 {
		nodes := parseHiveServer2Info(hsInfos)
		rand.Shuffle(len(nodes), func(i, j int) {
			nodes[i], nodes[j] = nodes[j], nodes[i]
		})
		var lastErr error
		for _, node := range nodes {
			port, err := strconv.Atoi(node["port"])
			if err != nil {
				continue
			}
			conn, err := innerConnect(context.TODO(), node["host"], port, auth, configuration)
			if err != nil {
				// Let's try to connect to the next one
				lastErr = err
				continue
			}
			return conn, nil
		}
		message := fmt.Sprintf("all Hive servers of the specified Zookeeper namespace %s are unavailable", namespace)
		if lastErr != nil {
			return nil, errors.WithMessage(lastErr, message)
		}
		return nil, errors.New(message)
	} else {
		return nil, errors.Errorf("no Hive server is registered in the specified Zookeeper namespace %s",
			namespace)
	}

}

// Connect to hive server
func Connect(host string, port int, auth string,
	configuration *ConnectConfiguration) (conn *Connection, err error) {
	return innerConnect(context.TODO(), host, port, auth, configuration)
}

func parseHiveServer2Info(hsInfos []string) []map[string]string {
	results := make([]map[string]string, len(hsInfos))
	actualCount := 0

	for _, hsInfo := range hsInfos {
		validFormat := false
		node := make(map[string]string)

		for _, param := range strings.Split(hsInfo, ";") {
			kvPair := strings.Split(param, "=")
			if len(kvPair) < 2 {
				break
			}
			if kvPair[0] == "serverUri" {
				// An IPv6 address also has colons, the port is after the last one
				if separator := strings.LastIndex(kvPair[1], ":"); separator >= 0 {
					node["host"] = strings.Trim(kvPair[1][:separator], "[]")
					node["port"] = kvPair[1][separator+1:]
					validFormat = len(node["host"]) != 0 && len(node["port"]) != 0
				} else {
					break
				}
			} else {
				node[kvPair[0]] = kvPair[1]
			}
		}
		if validFormat {
			results[actualCount] = node
			actualCount++
		}
	}
	return results[0:actualCount]
}

func dial(ctx context.Context, addr string, dialFn DialContextFunc, timeout time.Duration) (net.Conn, error) {
	dctx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		dctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return dialFn(dctx, "tcp", addr)
}

// joinHostPort returns the address of the server. An IPv6 host can be between brackets or not.
func joinHostPort(host string, port int) string {
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}

// credentialsMu is needed because goroutines that are connecting can share the configuration
var credentialsMu sync.Mutex

// fillCredentials writes the default username and password to a configuration that doesn't have them.
// It returns the ones to use.
func fillCredentials(username, password *string) (string, string, error) {
	credentialsMu.Lock()
	defer credentialsMu.Unlock()
	if *username == "" {
		_user, err := user.Current()
		if err != nil {
			return "", "", errors.WithMessage(err, "Can't determine the username")
		}
		*username = strings.Replace(_user.Name, " ", "", -1)
		if *username == "" {
			// Name is the full name, it's normal that a user in a container doesn't have it
			*username = _user.Username
		}
	}
	// password may not matter but can't be empty
	if *password == "" {
		*password = "x"
	}
	return *username, *password, nil
}

// tlsConfiguration returns nil if TLS isn't used
func tlsConfiguration(configuration *ConnectConfiguration) *tls.Config {
	if configuration.TLSConfig == nil {
		return nil
	}
	// It's a copy because the configuration can be shared by several connections
	tlsConfig := configuration.TLSConfig.Clone()
	if tlsConfig.MinVersion == 0 {
		// It's also the default in thrift, there are servers that don't support newer versions
		tlsConfig.MinVersion = tls.VersionTLS10
	}
	return tlsConfig
}

// openSocket connects to the server in binary mode, using TLS if it's configured
func openSocket(ctx context.Context, host string, port int, configuration *ConnectConfiguration) (thrift.TTransport, error) {
	addr := joinHostPort(host, port)
	tlsConfig := tlsConfiguration(configuration)
	socketConfiguration := &thrift.TConfiguration{
		ConnectTimeout: configuration.ConnectTimeout,
		SocketTimeout:  configuration.SocketTimeout,
		TLSConfig:      tlsConfig,
	}

	if configuration.DialContext == nil {
		var socket thrift.TTransport
		if tlsConfig != nil {
			socket = thrift.NewTSSLSocketConf(addr, socketConfiguration)
		} else {
			socket = thrift.NewTSocketConf(addr, socketConfiguration)
		}
		if err := socket.Open(); err != nil {
			return nil, err
		}
		return socket, nil
	}

	if configuration.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, configuration.ConnectTimeout)
		defer cancel()
	}
	netConn, err := configuration.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	// Thrift doesn't start TLS in a connection that is already open. The dial function may have done it,
	// and *tls.Conn can be embedded in another type.
	_, usesTLS := netConn.(interface{ ConnectionState() tls.ConnectionState })
	if !usesTLS && tlsConfig != nil {
		if tlsConfig.ServerName == "" {
			tlsConfig.ServerName = host
		}
		tlsConn := tls.Client(netConn, tlsConfig)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			netConn.Close()
			return nil, err
		}
		netConn = tlsConn
	}
	return thrift.NewTSocketFromConnConf(netConn, socketConfiguration), nil
}

// newBinaryTransport connects to the server and returns an open transport
func newBinaryTransport(ctx context.Context, host string, port int, auth, username, password string,
	configuration *ConnectConfiguration) (transport thrift.TTransport, err error) {

	var mechanism string
	var saslConfiguration map[string]string
	switch auth {
	case "NOSASL":
	case "NONE", "LDAP", "CUSTOM":
		mechanism = "PLAIN"
		saslConfiguration = map[string]string{"username": username, "password": password}
	case "KERBEROS":
		mechanism = "GSSAPI"
		saslConfiguration = map[string]string{"service": configuration.Service}
	case "DIGEST-MD5":
		mechanism = "DIGEST-MD5"
		saslConfiguration = map[string]string{"username": username, "password": password, "service": configuration.Service}
	default:
		return nil, errors.Errorf("Unrecognized auth %q for the binary transport mode", auth)
	}

	socket, err := openSocket(ctx, host, port, configuration)
	if err != nil {
		return nil, err
	}
	if mechanism == "" {
		return thrift.NewTBufferedTransport(socket, 4096), nil
	}

	defer func() {
		if err != nil {
			socket.Close()
		}
	}()
	maxSize := configuration.MaxSize
	if maxSize == 0 {
		maxSize = DEFAULT_MAX_LENGTH
	}
	transport, err = NewTSaslTransport(socket, host, mechanism, saslConfiguration, maxSize)
	if err != nil {
		return nil, err
	}
	return transport, transport.Open()
}

// newHTTPTransport returns a transport and the http client it uses, which connects when it's needed
func newHTTPTransport(ctx context.Context, host string, port int, auth, username, password string,
	configuration *ConnectConfiguration) (thrift.TTransport, *http.Client, error) {

	var authorization string
	switch auth {
	case "NONE", "LDAP", "CUSTOM", "NOSASL":
		authorization = "Basic " + base64.StdEncoding.EncodeToString([]byte(username+":"+password))
	case "KERBEROS":
		mechanism, err := newGSSAPIMechanism(configuration.Service)
		if err != nil {
			return nil, nil, err
		}
		// Kerberos fails too when the server can't be reached, for example if the host is wrong,
		// but its error doesn't explain the problem
		socket, err := openSocket(ctx, host, port, configuration)
		if err != nil {
			return nil, nil, err
		}
		socket.Close()
		token, err := gosasl.NewSaslClient(host, mechanism).Start()
		if err != nil {
			return nil, nil, err
		}
		if len(token) == 0 {
			return nil, nil, errors.New("Gssapi init context returned an empty token. Probably the service is empty in the configuration")
		}
		authorization = "Negotiate " + base64.StdEncoding.EncodeToString(token)
	default:
		return nil, nil, errors.Errorf("Unrecognized auth %q for the http transport mode", auth)
	}

	httpClient, protocol, err := getHTTPClient(configuration)
	if err != nil {
		return nil, nil, err
	}
	httpClient.Jar, err = cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	if err != nil {
		return nil, nil, err
	}

	address := protocol + "://" + joinHostPort(host, port) + "/" + configuration.HTTPPath
	transport, err := thrift.NewTHttpClientWithOptions(address, thrift.THttpClientOptions{Client: httpClient})
	if err != nil {
		return nil, nil, err
	}
	// The credentials can't be in the URL. The http client would copy the headers of each request to add
	// them, so CookieDedupTransport wouldn't remove the cookies from the headers that thrift reuses.
	if httpTransport, ok := transport.(*thrift.THttpClient); ok {
		httpTransport.SetHeader("Authorization", authorization)
	}
	return transport, httpClient, nil
}

// lockedClient sends one request at a time. In thrift goroutines that share a connection
// can read the response of each other.
type lockedClient struct {
	thrift.TClient
	mu sync.Mutex
}

func (c *lockedClient) Call(ctx context.Context, method string, args, result thrift.TStruct) (thrift.ResponseMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.TClient.Call(ctx, method, args, result)
}

func innerConnect(ctx context.Context, host string, port int, auth string,
	configuration *ConnectConfiguration) (conn *Connection, err error) {

	if configuration == nil {
		configuration = NewConnectConfiguration()
	}
	username, password, err := fillCredentials(&configuration.Username, &configuration.Password)
	if err != nil {
		return nil, err
	}

	database := configuration.Database
	if database == "" {
		database = "default"
	}
	connection := &Connection{
		host:                host,
		port:                port,
		database:            database,
		auth:                auth,
		kerberosServiceName: "",
		configuration:       configuration,
	}

	switch configuration.TransportMode {
	case "binary", "":
		connection.transport, err = newBinaryTransport(ctx, host, port, auth, username, password, configuration)
	case "http":
		connection.transport, connection.httpClient, err = newHTTPTransport(ctx, host, port, auth, username, password, configuration)
	default:
		err = errors.Errorf("Unrecognized transport mode %q", configuration.TransportMode)
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			connection.Close()
		}
	}()

	protocolFactory := thrift.NewTBinaryProtocolFactoryDefault()
	iprot := protocolFactory.GetProtocol(connection.transport)
	oprot := protocolFactory.GetProtocol(connection.transport)
	connection.client = hiveserver.NewTCLIServiceClient(&lockedClient{TClient: thrift.NewTStandardClient(iprot, oprot)})

	openSession := hiveserver.NewTOpenSessionReq()
	openSession.ClientProtocol = hiveserver.TProtocolVersion_HIVE_CLI_SERVICE_PROTOCOL_V6
	openSession.Configuration = configuration.HiveConfiguration
	openSession.Username = &username
	openSession.Password = &password
	// Context is ignored
	response, err := connection.client.OpenSession(context.Background(), openSession)
	if err != nil {
		return nil, err
	}
	if !success(safeStatus(response.GetStatus())) {
		return nil, newStatusError("Error opening the session", response.GetStatus())
	}
	if response.SessionHandle == nil {
		return nil, errors.New("Error opening the session: the server didn't return a session")
	}
	connection.sessionHandle = response.SessionHandle

	if configuration.Database != "" {
		cursor := connection.Cursor()
		defer cursor.Close()
		cursor.Exec(context.Background(), "USE "+configuration.Database)
		if cursor.Err != nil {
			return nil, cursor.Err
		}
	}

	return connection, nil
}

type CookieDedupTransport struct {
	http.RoundTripper
}

// RoundTrip removes duplicate cookies (cookies with the same name) from the request
// This is a mitigation for the issue where Hive/Impala cookies get duplicated in the response
func (d *CookieDedupTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cookieMap := map[string]string{}
	for _, cookie := range req.Cookies() {
		cookieMap[cookie.Name] = cookie.Value
	}

	req.Header.Del("Cookie")

	for key, value := range cookieMap {
		req.AddCookie(&http.Cookie{Name: key, Value: value})
	}

	resp, err := d.RoundTripper.RoundTrip(req)

	return resp, err
}

// CloseIdleConnections is what http.Client.CloseIdleConnections calls
func (d *CookieDedupTransport) CloseIdleConnections() {
	if transport, ok := d.RoundTripper.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}

func getHTTPClient(configuration *ConnectConfiguration) (httpClient *http.Client, protocol string, err error) {
	dialFn := configuration.DialContext
	if dialFn == nil {
		dialFn = (&net.Dialer{}).DialContext
	}
	dialContext := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return dial(ctx, addr, dialFn, configuration.ConnectTimeout)
	}
	if configuration.TLSConfig != nil {
		httpClient = &http.Client{
			Timeout: configuration.HttpTimeout,
			Transport: &http.Transport{
				TLSClientConfig:     tlsConfiguration(configuration),
				TLSHandshakeTimeout: configuration.ConnectTimeout,
				DialContext:         dialContext,
				DisableKeepAlives:   configuration.DisableKeepAlives,
			},
		}
		protocol = "https"
	} else {
		httpClient = &http.Client{
			Timeout: configuration.HttpTimeout,
			Transport: &http.Transport{
				DialContext:       dialContext,
				DisableKeepAlives: configuration.DisableKeepAlives,
			},
		}
		protocol = "http"
	}

	httpClient.Transport = &CookieDedupTransport{httpClient.Transport}

	return
}

// Cursor creates a cursor from a connection
func (c *Connection) Cursor() *Cursor {
	return &Cursor{
		conn: c,
		// The generated client writes to its fields after each request, cursors only share the locked one
		client: hiveserver.NewTCLIServiceClient(c.client.Client_()),
		queue:  make([]*hiveserver.TColumn, 0),
	}
}

// Close closes a session
func (c *Connection) Close() error {
	var err error
	if c.sessionHandle != nil {
		err = c.closeSession()
	}
	if c.transport != nil {
		if errTransport := c.transport.Close(); err == nil {
			err = errTransport
		}
	}
	if c.httpClient != nil {
		// Otherwise the last connection would stay open, waiting for more requests
		c.httpClient.CloseIdleConnections()
	}
	return err
}

func (c *Connection) closeSession() error {
	closeRequest := hiveserver.NewTCloseSessionReq()
	closeRequest.SessionHandle = c.sessionHandle
	// This context is ignored
	responseClose, err := c.client.CloseSession(context.Background(), closeRequest)
	if err != nil {
		return err
	}
	if !success(safeStatus(responseClose.GetStatus())) {
		return newStatusError("Error closing the session", responseClose.GetStatus())
	}
	return nil
}

const _RUNNING = 0
const _FINISHED = 1
const _NONE = 2
const _CONTEXT_DONE = 3
const _ASYNC_ENDED = 5

// Cursor is used for fetching the rows after a query.
// It can't be used by several goroutines at the same time, but they can use cursors of the same connection.
type Cursor struct {
	conn            *Connection
	client          *hiveserver.TCLIServiceClient
	operationHandle *hiveserver.TOperationHandle
	queue           []*hiveserver.TColumn
	columnIndex     int
	totalRows       int
	state           int
	newData         bool
	Err             error
	description     [][]string
	hasResultSet    bool
	mayHaveRows     bool  // The server said that there isn't a result set, but the statement hasn't finished
	cancelled       bool  // With Cancel
	executeErr      error // Why there isn't an operation
	fetchErr        error // Error fetching rows that FetchOne and RowMap haven't returned yet

	// Caller is responsible for managing this channel
	Logs chan<- []string
}

// checkOperation returns an error if there's nothing to ask the server about.
// Hive closes the connection when it receives a request without an operation.
func (c *Cursor) checkOperation() error {
	if c.operationHandle != nil {
		return nil
	}
	if c.executeErr != nil {
		return c.executeErr
	}
	return errors.New("There isn't any operation, a statement has to be executed first")
}

// WaitForCompletion waits for an async operation to finish
func (c *Cursor) WaitForCompletion(ctx context.Context) {
	for {
		operationStatus := c.Poll(true)
		if c.Err != nil {
			return
		}
		if !isRunning(operationStatus) {
			c.Err = operationError(operationStatus)
			return
		}

		if c.Logs != nil {
			if c.Err = c.sendLogs(ctx, c.fetchLogs); c.Err != nil {
				return
			}
		}

		c.waitPollInterval(ctx)
		if ctx.Err() != nil {
			c.Err = contextError{"Context was done before the query was executed", ctx.Err()}
			c.state = _CONTEXT_DONE
			return
		}
	}
}

func (c *Cursor) waitPollInterval(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(c.conn.configuration.PollIntervalInMillis) * time.Millisecond):
	}
}

func isRunning(operationStatus *hiveserver.TGetOperationStatusResp) bool {
	if operationStatus.OperationState == nil {
		return false
	}
	state := *operationStatus.OperationState
	return state == hiveserver.TOperationState_INITIALIZED_STATE || state == hiveserver.TOperationState_RUNNING_STATE || state == hiveserver.TOperationState_PENDING_STATE
}

// operationError returns an error if an operation that isn't running anymore didn't finish successfully
func operationError(operationStatus *hiveserver.TGetOperationStatusResp) error {
	if operationStatus.OperationState == nil || *operationStatus.OperationState == hiveserver.TOperationState_FINISHED_STATE {
		return nil
	}
	msg := operationStatus.GetTaskStatus()
	if msg == "" || msg == "[]" {
		msg = operationStatus.GetErrorMessage()
	}
	if msg == "" && operationStatus.Status != nil {
		msg = operationStatus.Status.GetErrorMessage()
	}
	if msg == "" {
		msg = fmt.Sprintf("gohive: operation in state (%v) without task status or error message", operationStatus.OperationState)
	}
	hiveError := HiveError{
		error:     errors.New(msg),
		Message:   operationStatus.GetErrorMessage(),
		ErrorCode: int(operationStatus.GetErrorCode()),
	}
	if hiveError.Message == "" {
		hiveError.Message = msg
	}
	return hiveError
}

// Exec issues a synchronous query.
func (c *Cursor) Exec(ctx context.Context, query string) {
	c.Execute(ctx, query, false)
}

// Execute sends a query to hive for execution with a context
func (c *Cursor) Execute(ctx context.Context, query string, async bool) {
	c.executeAsync(ctx, query)
	if !async {
		// We cannot trust in setting executeReq.RunAsync = true
		// because if the context ends the operation can't be cancelled cleanly
		if c.Err == nil {
			c.WaitForCompletion(ctx)
		}
		if c.Err != nil {
			if c.state == _CONTEXT_DONE {
				c.handleDoneContext()
			}
			return
		}

		// Flush logs after execution is finished
		if c.Logs != nil {
			c.Err = c.sendLogs(ctx, c.remainingLogs)
		}

		c.state = _ASYNC_ENDED
	} else {
		c.mayHaveRows = c.operationHandle != nil && !c.hasResultSet
	}
}

// handleDoneContext cancels the operation and closes it. The error is still the one of the context.
func (c *Cursor) handleDoneContext() {
	originalError := c.Err
	if c.operationHandle != nil {
		c.Cancel()
	}
	c.resetState()
	c.Err = originalError
	c.state = _FINISHED
}

func (c *Cursor) executeAsync(ctx context.Context, query string) {
	c.resetState()

	c.state = _RUNNING
	executeReq := hiveserver.NewTExecuteStatementReq()
	executeReq.SessionHandle = c.conn.sessionHandle
	executeReq.Statement = query
	executeReq.RunAsync = true

	responseExecute, err := c.client.ExecuteStatement(ctx, executeReq)
	if err != nil {
		// This only happens in http mode, the context is ignored in binary mode
		if errors.Is(err, ctx.Err()) {
			c.state = _CONTEXT_DONE
		}
	} else if !success(safeStatus(responseExecute.GetStatus())) {
		err = newStatusError("Error while executing query", responseExecute.GetStatus())
	} else if responseExecute.OperationHandle == nil {
		err = errors.New("Error while executing query: the server didn't return an operation")
	}
	if err != nil {
		c.Err = err
		c.executeErr = err
		return
	}

	c.operationHandle = responseExecute.OperationHandle
	c.hasResultSet = responseExecute.OperationHandle.HasResultSet
}

// Poll returns the current status of the last operation
func (c *Cursor) Poll(getProgress bool) (status *hiveserver.TGetOperationStatusResp) {
	if c.Err = c.checkOperation(); c.Err != nil {
		return nil
	}
	progressGet := getProgress
	pollRequest := hiveserver.NewTGetOperationStatusReq()
	pollRequest.OperationHandle = c.operationHandle
	pollRequest.GetProgressUpdate = &progressGet
	var responsePoll *hiveserver.TGetOperationStatusResp
	// Context ignored
	responsePoll, c.Err = c.client.GetOperationStatus(context.Background(), pollRequest)
	if c.Err != nil {
		return nil
	}
	if !success(safeStatus(responsePoll.GetStatus())) {
		c.Err = newStatusError("Error getting the status of the operation", responsePoll.GetStatus())
		return nil
	}
	// If the server compiles the statements asynchronously it doesn't know this when they are executed
	if responsePoll.GetHasResultSet() {
		c.hasResultSet = true
	}
	if !isRunning(responsePoll) {
		c.mayHaveRows = false
	}
	return responsePoll
}

// FetchLogs returns all the Hive execution logs for the latest query up to the current point
func (c *Cursor) FetchLogs() []string {
	logs, err := c.fetchLogs()
	if err != nil {
		c.Err = err
	}
	return logs
}

func (c *Cursor) fetchLogs() ([]string, error) {
	if err := c.checkOperation(); err != nil {
		return nil, err
	}
	logRequest := hiveserver.NewTFetchResultsReq()
	logRequest.OperationHandle = c.operationHandle
	logRequest.Orientation = hiveserver.TFetchOrientation_FETCH_NEXT
	logRequest.MaxRows = c.fetchSize()
	// FetchType 1 is "logs"
	logRequest.FetchType = 1

	resp, err := c.client.FetchResults(context.Background(), logRequest)
	if err != nil {
		return nil, err
	}
	if !success(safeStatus(resp.GetStatus())) {
		return nil, newStatusError("Error fetching the logs", resp.GetStatus())
	}
	if resp.Results == nil {
		return nil, nil
	}

	// resp contains 1 row, with a column for each line in the log
	cols := resp.Results.GetColumns()
	var logs []string

	for _, col := range cols {
		if col.IsSetStringVal() {
			logs = append(logs, col.StringVal.Values...)
		}
	}

	return logs, nil
}

// remainingLogs returns all the logs that haven't been fetched. Each request returns FetchSize lines at most.
func (c *Cursor) remainingLogs() ([]string, error) {
	var logs []string
	for {
		batch, err := c.fetchLogs()
		logs = append(logs, batch...)
		if err != nil || int64(len(batch)) < c.fetchSize() {
			return logs, err
		}
	}
}

// sendLogs sends to the channel the logs returned by fetch. If the server can't return them,
// because they can be disabled, the statement doesn't fail.
func (c *Cursor) sendLogs(ctx context.Context, fetch func() ([]string, error)) error {
	logs, err := fetch()
	if _, ok := err.(HiveError); err != nil && !ok {
		return err
	}
	select {
	case c.Logs <- logs:
	case <-ctx.Done():
	}
	return nil
}

// Finished returns true if the last async operation has finished. If it didn't finish successfully
// Err has the reason, unless it was cancelled with Cancel.
func (c *Cursor) Finished() bool {
	operationStatus := c.Poll(true)

	if c.Err != nil {
		return true
	}
	if isRunning(operationStatus) {
		return false
	}
	if !c.cancelled || operationStatus.GetOperationState() != hiveserver.TOperationState_CANCELED_STATE {
		c.Err = operationError(operationStatus)
	}
	return true
}

func success(status *hiveserver.TStatus) bool {
	statusCode := status.GetStatusCode()
	return statusCode == hiveserver.TStatusCode_SUCCESS_STATUS || statusCode == hiveserver.TStatusCode_SUCCESS_WITH_INFO_STATUS
}

func (c *Cursor) fetchIfEmpty(ctx context.Context) {
	c.Err = nil
	if c.totalRows == c.columnIndex {
		if c.fetchErr != nil {
			// It's the error of HasMore. If the rows were fetched again the ones that failed could be skipped.
			c.Err = c.fetchErr
		} else {
			c.queue = nil
			if !c.HasMore(ctx) {
				c.Err = errors.New("No more rows are left")
			}
		}
		// Once it's returned the rows can be fetched again
		c.fetchErr = nil
	}
}

// RowMap returns one row as a map. Advances the cursor one
func (c *Cursor) RowMap(ctx context.Context) map[string]interface{} {
	c.Err = nil
	c.fetchIfEmpty(ctx)
	if c.Err != nil {
		return nil
	}

	d := c.Description()
	if c.Err != nil {
		return nil
	}
	if len(d) != len(c.queue) {
		c.Err = errors.Errorf("The description has %d columns but the rows have %d", len(d), len(c.queue))
		return nil
	}
	m := make(map[string]interface{}, len(c.queue))
	for i := 0; i < len(c.queue); i++ {
		value, err := columnValue(c.queue[i], c.columnIndex)
		if err != nil {
			c.Err = err
			return nil
		}
		m[d[i][0]] = value
	}
	if len(m) != len(d) {
		log.Printf("Some columns have the same name as per the description: %v, this makes it impossible to get the values using the RowMap API, please use the FetchOne API", d)
	}
	c.columnIndex++
	return m
}

// columnValue returns the value of a column in a row, it's nil for NULL
func columnValue(column *hiveserver.TColumn, row int) (interface{}, error) {
	var value interface{}
	var nulls []byte
	if column.IsSetBinaryVal() {
		value, nulls = column.BinaryVal.Values[row], column.BinaryVal.Nulls
	} else if column.IsSetByteVal() {
		value, nulls = column.ByteVal.Values[row], column.ByteVal.Nulls
	} else if column.IsSetI16Val() {
		value, nulls = column.I16Val.Values[row], column.I16Val.Nulls
	} else if column.IsSetI32Val() {
		value, nulls = column.I32Val.Values[row], column.I32Val.Nulls
	} else if column.IsSetI64Val() {
		value, nulls = column.I64Val.Values[row], column.I64Val.Nulls
	} else if column.IsSetStringVal() {
		value, nulls = column.StringVal.Values[row], column.StringVal.Nulls
	} else if column.IsSetDoubleVal() {
		value, nulls = column.DoubleVal.Values[row], column.DoubleVal.Nulls
	} else if column.IsSetBoolVal() {
		value, nulls = column.BoolVal.Values[row], column.BoolVal.Nulls
	} else {
		return nil, errors.Errorf("Empty column %v", column)
	}
	if isNull(nulls, row) {
		return nil, nil
	}
	return value, nil
}

// FetchOne returns one row and advances the cursor one
func (c *Cursor) FetchOne(ctx context.Context, dests ...interface{}) {
	c.Err = nil
	c.fetchIfEmpty(ctx)
	if c.Err != nil {
		return
	}

	if len(c.queue) != len(dests) {
		c.Err = errors.Errorf("%d arguments where passed for filling but the number of columns is %d", len(dests), len(c.queue))
		return
	}
	for i := 0; i < len(c.queue); i++ {
		if c.queue[i].IsSetBinaryVal() {
			if dests[i] == nil {
				dests[i] = c.queue[i].BinaryVal.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*[]byte)
			if !ok {
				c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].BinaryVal.Values[c.columnIndex], c.queue[i].BinaryVal.Values[c.columnIndex], i)
				return
			}
			if isNull(c.queue[i].BinaryVal.Nulls, c.columnIndex) {
				*d = nil
			} else {
				*d = c.queue[i].BinaryVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetByteVal() {
			if dests[i] == nil {
				dests[i] = c.queue[i].ByteVal.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*int8)
			if !ok {
				d, ok := dests[i].(**int8)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].ByteVal.Values[c.columnIndex], c.queue[i].ByteVal.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].ByteVal.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(int8)
					}
					**d = c.queue[i].ByteVal.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].ByteVal.Values[c.columnIndex]
			}

		} else if c.queue[i].IsSetI16Val() {
			if dests[i] == nil {
				dests[i] = c.queue[i].I16Val.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*int16)
			if !ok {
				d, ok := dests[i].(**int16)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].I16Val.Values[c.columnIndex], c.queue[i].I16Val.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].I16Val.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(int16)
					}
					**d = c.queue[i].I16Val.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].I16Val.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetI32Val() {
			if dests[i] == nil {
				dests[i] = c.queue[i].I32Val.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*int32)
			if !ok {
				d, ok := dests[i].(**int32)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].I32Val.Values[c.columnIndex], c.queue[i].I32Val.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].I32Val.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(int32)
					}
					**d = c.queue[i].I32Val.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].I32Val.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetI64Val() {
			if dests[i] == nil {
				dests[i] = c.queue[i].I64Val.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*int64)
			if !ok {
				d, ok := dests[i].(**int64)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].I64Val.Values[c.columnIndex], c.queue[i].I64Val.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].I64Val.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(int64)
					}
					**d = c.queue[i].I64Val.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].I64Val.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetStringVal() {
			if dests[i] == nil {
				dests[i] = c.queue[i].StringVal.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*string)
			if !ok {
				d, ok := dests[i].(**string)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].StringVal.Values[c.columnIndex], c.queue[i].StringVal.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(string)
					}
					**d = c.queue[i].StringVal.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetDoubleVal() {
			if dests[i] == nil {
				dests[i] = c.queue[i].DoubleVal.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*float64)
			if !ok {
				d, ok := dests[i].(**float64)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].DoubleVal.Values[c.columnIndex], c.queue[i].DoubleVal.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].DoubleVal.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(float64)
					}
					**d = c.queue[i].DoubleVal.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].DoubleVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetBoolVal() {
			if dests[i] == nil {
				dests[i] = c.queue[i].BoolVal.Values[c.columnIndex]
				continue
			}
			d, ok := dests[i].(*bool)
			if !ok {
				d, ok := dests[i].(**bool)
				if !ok {
					c.Err = errors.Errorf("Unexpected data type %T for value %v (should be %T) index is %v", dests[i], c.queue[i].BoolVal.Values[c.columnIndex], c.queue[i].BoolVal.Values[c.columnIndex], i)
					return
				}

				if isNull(c.queue[i].BoolVal.Nulls, c.columnIndex) {
					*d = nil
				} else {
					if *d == nil {
						*d = new(bool)
					}
					**d = c.queue[i].BoolVal.Values[c.columnIndex]
				}
			} else {
				*d = c.queue[i].BoolVal.Values[c.columnIndex]
			}
		} else {
			c.Err = errors.Errorf("Empty column %v", c.queue[i])
			return
		}
	}
	c.columnIndex++

	return
}

func isNull(nulls []byte, position int) bool {
	index := position / 8
	if len(nulls) > index {
		b := nulls[index]
		return (b & (1 << (uint)(position%8))) != 0
	}
	return false
}

// Description return a map with the names of the columns and their types
// must be called after a FetchResult request
// a context should be added here but seems to be ignored by thrift
func (c *Cursor) Description() [][]string {
	if c.description != nil {
		return c.description
	}
	if err := c.checkOperation(); err != nil {
		c.Err = err
		return nil
	}

	metaRequest := hiveserver.NewTGetResultSetMetadataReq()
	metaRequest.OperationHandle = c.operationHandle
	metaResponse, err := c.client.GetResultSetMetadata(context.Background(), metaRequest)
	if err != nil {
		c.Err = err
		return nil
	}
	if !success(safeStatus(metaResponse.GetStatus())) {
		c.Err = newStatusError("Error getting the columns", metaResponse.GetStatus())
		return nil
	}
	if metaResponse.Schema == nil {
		c.Err = errors.New("Error getting the columns: the server didn't return them")
		return nil
	}
	m := make([][]string, len(metaResponse.Schema.Columns))
	for i, column := range metaResponse.Schema.Columns {
		m[i] = []string{column.ColumnName, ""}
		for _, typeDesc := range column.TypeDesc.Types {
			if typeDesc.PrimitiveEntry != nil {
				m[i][1] = typeDesc.PrimitiveEntry.Type.String()
			}
		}
	}
	c.description = m
	return m
}

// HasMore returns whether more rows can be fetched from the server. It also returns true if there's an
// error fetching them, it's in Err and the next FetchOne or RowMap returns it too.
// If the server hasn't said that an async statement returns rows, it waits until the statement finishes to know it.
func (c *Cursor) HasMore(ctx context.Context) bool {
	c.Err = nil
	c.fetchErr = nil
	if c.totalRows != c.columnIndex {
		return true
	}
	if c.mayHaveRows {
		if c.Err = c.waitForResultSet(ctx); c.Err != nil {
			return true
		}
	}
	if c.state == _FINISHED || (c.operationHandle != nil && !c.hasResultSet) {
		return false
	}
	// HasMoreRows is always false in Hive, even if there are more rows,
	// so another roundtrip has to be done to know if all of them have been fetched
	c.Err = c.pollUntilData(ctx)
	return c.Err != nil || c.totalRows != c.columnIndex
}

func (c *Cursor) Error() error {
	return c.Err
}

// waitForResultSet waits until the statement finishes. With hive.server2.async.exec.async.compile=true Hive replies
// before compiling it, and says that there isn't a result set. It doesn't say when it has been compiled.
func (c *Cursor) waitForResultSet(ctx context.Context) error {
	for ctx.Err() == nil {
		if c.Finished() {
			c.fetchErr = c.Err
			return c.Err
		}
		c.waitPollInterval(ctx)
	}
	return contextError{"Context is done", ctx.Err()}
}

// pollUntilData fetches until there are rows, or until the server says that there won't be more
func (c *Cursor) pollUntilData(ctx context.Context) error {
	for ctx.Err() == nil {
		if c.fetchErr = c.fetchRows(); c.fetchErr != nil {
			return c.fetchErr
		}
		if c.state == _FINISHED {
			// All the rows have been read, so it doesn't matter if the context ended during this request
			return nil
		}
		if c.totalRows > 0 {
			break
		}
		// There are no rows yet but there will be
		c.waitPollInterval(ctx)
	}
	if ctx.Err() != nil {
		// If there are rows they aren't lost, they can be read with another context
		return contextError{"Context is done", ctx.Err()}
	}
	return nil
}

func (c *Cursor) fetchRows() error {
	if err := c.checkOperation(); err != nil {
		return err
	}
	fetchRequest := hiveserver.NewTFetchResultsReq()
	fetchRequest.OperationHandle = c.operationHandle
	fetchRequest.Orientation = hiveserver.TFetchOrientation_FETCH_NEXT
	fetchRequest.MaxRows = c.fetchSize()
	// If the request was interrupted the rows that the server is sending would be lost
	responseFetch, err := c.client.FetchResults(context.Background(), fetchRequest)
	if err != nil {
		return err
	}
	if safeStatus(responseFetch.GetStatus()).GetStatusCode() == hiveserver.TStatusCode_STILL_EXECUTING_STATUS {
		// Impala sends it, without results, if the query needs more time
		c.queue, c.columnIndex, c.totalRows = nil, 0, 0
		return nil
	}
	if !success(safeStatus(responseFetch.GetStatus())) {
		return newStatusError("Error fetching the results", responseFetch.GetStatus())
	}
	return c.parseResults(responseFetch)
}

// fetchSize returns how many rows to ask for, if it was zero the server would never return any
func (c *Cursor) fetchSize() int64 {
	if c.conn.configuration.FetchSize <= 0 {
		return DEFAULT_FETCH_SIZE
	}
	return c.conn.configuration.FetchSize
}

// Cancels the current operation
func (c *Cursor) Cancel() {
	if c.Err = c.checkOperation(); c.Err != nil {
		return
	}
	cancelRequest := hiveserver.NewTCancelOperationReq()
	cancelRequest.OperationHandle = c.operationHandle
	var responseCancel *hiveserver.TCancelOperationResp
	// This context is simply ignored
	responseCancel, c.Err = c.client.CancelOperation(context.Background(), cancelRequest)
	if c.Err != nil {
		return
	}
	if !success(safeStatus(responseCancel.GetStatus())) {
		c.Err = newStatusError("Error cancelling the operation", responseCancel.GetStatus())
		return
	}
	c.cancelled = true
}

// Close closes the cursor
func (c *Cursor) Close() {
	c.Err = c.resetState()
}

func (c *Cursor) resetState() error {
	c.Err = nil
	c.queue = nil
	c.columnIndex = 0
	c.totalRows = 0
	c.state = _NONE
	c.description = nil
	c.newData = false
	c.hasResultSet = false
	c.mayHaveRows = false
	c.cancelled = false
	c.executeErr = nil
	c.fetchErr = nil
	if c.operationHandle != nil {
		closeRequest := hiveserver.NewTCloseOperationReq()
		closeRequest.OperationHandle = c.operationHandle
		// This context is ignored
		responseClose, err := c.client.CloseOperation(context.Background(), closeRequest)
		c.operationHandle = nil
		if err != nil {
			return err
		}
		if !success(safeStatus(responseClose.GetStatus())) {
			return newStatusError("Error closing the operation", responseClose.GetStatus())
		}
		return nil
	}
	return nil
}

func (c *Cursor) parseResults(response *hiveserver.TFetchResultsResp) (err error) {
	if response.Results == nil {
		return errors.New("Error fetching the results: the server didn't return them")
	}
	c.queue = response.Results.GetColumns()
	c.columnIndex = 0
	c.totalRows = 0
	// There aren't columns if the server returns a result set for statements like CREATE TABLE
	if len(c.queue) > 0 || len(response.Results.Rows) > 0 {
		totalRows, err := getTotalRows(c.queue)
		if err != nil {
			return err
		}
		c.totalRows = totalRows
	}
	c.newData = c.totalRows > 0
	if !c.newData && !response.GetHasMoreRows() {
		c.state = _FINISHED
	}
	return nil
}

func getTotalRows(columns []*hiveserver.TColumn) (int, error) {
	for _, el := range columns {
		if el.IsSetBinaryVal() {
			return len(el.BinaryVal.Values), nil
		} else if el.IsSetByteVal() {
			return len(el.ByteVal.Values), nil
		} else if el.IsSetI16Val() {
			return len(el.I16Val.Values), nil
		} else if el.IsSetI32Val() {
			return len(el.I32Val.Values), nil
		} else if el.IsSetI64Val() {
			return len(el.I64Val.Values), nil
		} else if el.IsSetBoolVal() {
			return len(el.BoolVal.Values), nil
		} else if el.IsSetDoubleVal() {
			return len(el.DoubleVal.Values), nil
		} else if el.IsSetStringVal() {
			return len(el.StringVal.Values), nil
		} else {
			return -1, errors.Errorf("Unrecognized column type %T", el)
		}
	}
	return 0, errors.New("All columns seem empty")
}

func safeStatus(status *hiveserver.TStatus) *hiveserver.TStatus {
	if status == nil {
		return &DEFAULT_STATUS
	}
	return status
}

var DEFAULT_SQL_STATE = ""
var DEFAULT_ERROR_CODE = int32(-1)
var DEFAULT_ERROR_MESSAGE = "unknown error"
var DEFAULT_STATUS = hiveserver.TStatus{
	StatusCode:   hiveserver.TStatusCode_ERROR_STATUS,
	InfoMessages: nil,
	SqlState:     &DEFAULT_SQL_STATE,
	ErrorCode:    &DEFAULT_ERROR_CODE,
	ErrorMessage: &DEFAULT_ERROR_MESSAGE,
}

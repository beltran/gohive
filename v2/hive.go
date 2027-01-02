package gohive

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptrace"
	"os/user"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"database/sql/driver"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/v2/hiveserver"
	"github.com/beltran/gosasl"
	"github.com/pkg/errors"
	"golang.org/x/net/publicsuffix"
)

const defaultFetchSize int64 = 1000
const defaultMaxLength = 16384000

// closeSessionTimeout limits how long it can take to close the session when closing
// a connection, so a server that doesn't reply can't block the caller forever.
const closeSessionTimeout = 10 * time.Second

// Cursor states
const (
	_NONE = iota
	_RUNNING
	_FINISHED
	_ERROR
	_CONTEXT_DONE
	_ASYNC_ENDED
)

type dialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// connection holds the information for getting a cursor to hive.
type connection struct {
	host                string
	port                int
	username            string
	database            string
	auth                string
	kerberosServiceName string
	password            string
	sessionHandle       *hiveserver.TSessionHandle
	client              *hiveserver.TCLIServiceClient
	configuration       *connectConfiguration
	transport           thrift.TTransport
	netConn             net.Conn     // Underlying socket, only in binary mode
	httpClient          *http.Client // Only in http mode
	closed              bool
	mu                  sync.Mutex // Mutex to protect connection operations
	clientMu            sync.Mutex // Mutex to protect client operations
	// How long to wait, after a context ends, for the replies that are needed to clean up in the server.
	// In binary mode for all of them, see requestContext.
	gracePeriod time.Duration
	// The connection doesn't work anymore, see abortableClient
	broken atomic.Bool
	// The name of the server, empty until it's needed. See serverName
	product string
}

// connectConfiguration is the configuration for the connection
// The fields have to be filled manually but not all of them are required
// Depends on the auth and kind of connection.
type connectConfiguration struct {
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
	Database             string
	ConnectTimeout       time.Duration
	SocketTimeout        time.Duration
	HttpTimeout          time.Duration
	DialContext          dialContextFunc
	DisableKeepAlives    bool
	ParseTime            bool
	Loc                  *time.Location
	// Send the time that the context has left to the server, for it to stop the statement
	ServerTimeout bool
	// Maximum length of the data in bytes. Used for SASL.
	MaxSize uint32
}

// newConnectConfiguration returns a connect configuration, all with empty fields
func newConnectConfiguration() *connectConfiguration {
	return &connectConfiguration{
		Username:             "",
		Password:             "",
		Service:              "",
		HiveConfiguration:    nil,
		PollIntervalInMillis: 200,
		FetchSize:            defaultFetchSize,
		TransportMode:        "binary",
		HTTPPath:             "cliservice",
		TLSConfig:            nil,
		MaxSize:              defaultMaxLength,
		Loc:                  time.UTC,
	}
}

// HiveError is an error that the server replied to a request. errors.As finds it in the errors of the driver:
//
//	var hiveErr gohive.HiveError
//	if errors.As(err, &hiveErr) && hiveErr.SQLState == "42S02" {
//		// The table doesn't exist
//	}
type HiveError struct {
	// Message is the one of the server, without its stack trace.
	Message string
	// ErrorCode is the code of Hive, for example 10001 if a table doesn't exist. Spark always sends 0. They are listed in
	// https://github.com/apache/hive/blob/master/common/src/java/org/apache/hadoop/hive/ql/ErrorMsg.java
	ErrorCode int
	// SQLState is a code of five characters. It can be empty, and the servers don't always agree: if a table doesn't
	// exist it's 42S02 in Hive and 42P01 in Spark.
	SQLState string

	text string
}

// Error returns a text with all the fields.
func (e HiveError) Error() string {
	return cmp.Or(e.text, e.Message)
}

// newStatusError returns the error for a response with an unsuccessful status
func newStatusError(message string, status *hiveserver.TStatus) error {
	status = safeStatus(status)
	return HiveError{
		Message:   status.GetErrorMessage(),
		ErrorCode: int(status.GetErrorCode()),
		SQLState:  status.GetSqlState(),
		text:      message + ": " + statusString(status),
	}
}

// statusString is like TStatus.String, but with the values of the optional fields instead of their addresses
func statusString(status *hiveserver.TStatus) string {
	return fmt.Sprintf("TStatus({StatusCode:%s InfoMessages:%v SqlState:%s ErrorCode:%d ErrorMessage:%s})",
		status.StatusCode, status.InfoMessages, status.GetSqlState(), status.GetErrorCode(), status.GetErrorMessage())
}

// connect to hive server
func connect(ctx context.Context, host string, port int, auth string,
	configuration *connectConfiguration) (conn *connection, err error) {
	return innerConnect(ctx, host, port, auth, configuration)
}

// retryableError is one that isNetworkError can't recognize by its type.
type retryableError struct {
	error
}

func (e retryableError) Unwrap() error {
	return e.error
}

// isNetworkError returns whether connecting again, or to another server, could work. It has to be false if the server
// has replied something, like a wrong password: repeating it could lock the account. And also if it takes too long to
// reply to the login, because it could be opening a session each time.
func isNetworkError(err error) bool {
	var retryable retryableError
	if errors.As(err, &retryable) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		switch opErr.Op {
		case "dial":
			return true
		case "remote error", "local error": // The alerts of TLS
			return false
		}
		return !opErr.Timeout()
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// dial opens a TCP connection, honoring the custom dial function if there is one
func (c *connectConfiguration) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if c.ConnectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.ConnectTimeout)
		defer cancel()
	}
	if c.DialContext != nil {
		conn, err := c.DialContext(ctx, network, addr)
		if err != nil {
			err = retryableError{err} // It can be of any type, the ones of net.Dialer are net.OpError
		}
		return conn, err
	}
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

// dialBinary opens the socket for the binary mode, including the TLS handshake if TLS is used.
// In http mode this is all done by the http client.
func dialBinary(ctx context.Context, host string, port int, configuration *connectConfiguration) (net.Conn, error) {
	if configuration.ConnectTimeout > 0 {
		// The timeout is for the dial and the handshake as a whole
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, configuration.ConnectTimeout)
		defer cancel()
	}
	netConn, err := configuration.dial(ctx, "tcp", joinHostPort(host, port))
	if err != nil || configuration.TLSConfig == nil {
		return netConn, err
	}

	tlsConfig := tlsConfiguration(configuration)
	if tlsConfig.ServerName == "" {
		tlsConfig.ServerName = host
	}
	tlsConn := tls.Client(netConn, tlsConfig)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		netConn.Close()
		if ctx.Err() != nil {
			err = retryableError{err} // It took too long, but nothing has been sent yet
		}
		return nil, err
	}
	return tlsConn, nil
}

// tlsConfiguration returns a copy, the original can be shared by several connections
func tlsConfiguration(configuration *connectConfiguration) *tls.Config {
	tlsConfig := configuration.TLSConfig.Clone()
	if tlsConfig.MinVersion == 0 {
		// It's also the default in thrift, there are servers that don't support newer versions
		tlsConfig.MinVersion = tls.VersionTLS10
	}
	return tlsConfig
}

// joinHostPort returns the address of the server. An IPv6 host can be between brackets or not.
func joinHostPort(host string, port int) string {
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}

// newBinaryTransport returns an open transport for the binary mode, it uses netConn to communicate
func newBinaryTransport(netConn net.Conn, host string, auth string, configuration *connectConfiguration) (thrift.TTransport, error) {
	socket := thrift.NewTSocketFromConnConf(netConn, &thrift.TConfiguration{
		ConnectTimeout: configuration.ConnectTimeout,
		SocketTimeout:  configuration.SocketTimeout,
	})

	var mechanism string
	var saslConfiguration map[string]string
	switch auth {
	case "NOSASL":
		return thrift.NewTBufferedTransport(socket, 4096), nil
	case "NONE", "LDAP", "CUSTOM":
		mechanism = "PLAIN"
		saslConfiguration = map[string]string{"username": configuration.Username, "password": configuration.Password}
	case "KERBEROS":
		mechanism = "GSSAPI"
		saslConfiguration = map[string]string{"service": configuration.Service}
	case "DIGEST-MD5":
		mechanism = "DIGEST-MD5"
		saslConfiguration = map[string]string{"username": configuration.Username, "password": configuration.Password, "service": configuration.Service}
	default:
		return nil, errors.Errorf("unrecognized auth %q for the binary transport mode", auth)
	}

	transport, err := NewTSaslTransport(socket, host, mechanism, saslConfiguration, configuration.MaxSize)
	if err != nil {
		return nil, err
	}
	if err := transport.Open(); err != nil {
		return nil, err
	}
	return transport, nil
}

// newHTTPTransport returns a transport for the http mode and the http client it uses
func newHTTPTransport(ctx context.Context, host string, port int, auth string, configuration *connectConfiguration) (thrift.TTransport, *http.Client, error) {
	var authorization string
	switch auth {
	case "NONE", "LDAP", "CUSTOM", "NOSASL":
		// The credentials can't be in the URL. The http client would copy the headers of each request to add
		// them, and the cookies that cookieDedupTransport removes from the copy would accumulate in the original.
		credentials := configuration.Username + ":" + configuration.Password
		authorization = "Basic " + base64.StdEncoding.EncodeToString([]byte(credentials))
	case "KERBEROS":
		mechanism, err := newGSSAPIMechanism(configuration.Service)
		if err != nil {
			return nil, nil, err
		}
		// Kerberos fails too when the server can't be reached, for example if the host is wrong,
		// but its error doesn't explain the problem
		netConn, err := dialBinary(ctx, host, port, configuration)
		if err != nil {
			return nil, nil, err
		}
		netConn.Close()
		token, err := gosasl.NewSaslClient(host, mechanism).Start()
		if err != nil {
			return nil, nil, err
		}
		if len(token) == 0 {
			return nil, nil, errors.New("Gssapi init context returned an empty token. Probably the service is empty in the configuration")
		}
		authorization = "Negotiate " + base64.StdEncoding.EncodeToString(token)
	default:
		return nil, nil, errors.Errorf("unrecognized auth %q for the http transport mode", auth)
	}

	httpClient, protocol, err := getHTTPClient(configuration)
	if err != nil {
		return nil, nil, err
	}
	httpClient.Jar, err = cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	if err != nil {
		return nil, nil, err
	}

	address := protocol + "://" + joinHostPort(host, port) + "/" + strings.TrimPrefix(configuration.HTTPPath, "/")
	transport, err := thrift.NewTHttpClientWithOptions(address, thrift.THttpClientOptions{Client: httpClient})
	if err != nil {
		return nil, nil, err
	}
	if httpTransport, ok := transport.(*thrift.THttpClient); ok {
		httpTransport.SetHeader("Authorization", authorization)
	}
	return transport, httpClient, nil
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

func innerConnect(ctx context.Context, host string, port int, auth string,
	configuration *connectConfiguration) (result *connection, err error) {

	// The configuration is shared by all the connections of a pool, which can be opened
	// concurrently, so the defaults have to be filled in a copy.
	if configuration == nil {
		configuration = newConnectConfiguration()
	}
	configurationCopy := *configuration
	configuration = &configurationCopy

	if _, _, err = fillCredentials(&configuration.Username, &configuration.Password); err != nil {
		return nil, err
	}

	database := configuration.Database
	if database == "" {
		database = "default"
	}
	conn := &connection{
		host:                host,
		port:                port,
		database:            database,
		auth:                auth,
		kerberosServiceName: "",
		configuration:       configuration,
	}

	switch configuration.TransportMode {
	case "binary":
		conn.netConn, err = dialBinary(ctx, host, port, configuration)
	case "http":
		conn.transport, conn.httpClient, err = newHTTPTransport(ctx, host, port, auth, configuration)
	default:
		err = errors.Errorf("unrecognized transport mode %q", configuration.TransportMode)
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	opened := make(chan struct{}) // It's closed when the server has replied to the request for a session
	var opening bool
	stop := conn.abortWhenDone(ctx)
	defer func() {
		// The context may have ended without having called closeSocket yet, then stop returns true
		if !stop() || ctx.Err() != nil {
			// The connection was aborted. The server may not be replying, don't wait for it.
			result, err = nil, ctx.Err()
			conn.closeSocket()
			go func() {
				if opening {
					<-opened // To close the session too
				}
				conn.close()
			}()
		} else if err != nil {
			conn.close()
		}
	}()

	if conn.netConn != nil {
		conn.transport, err = newBinaryTransport(conn.netConn, host, auth, configuration)
		if err != nil {
			return nil, err
		}
	}
	conn.client = hiveserver.NewTCLIServiceClientFactory(conn.transport, thrift.NewTBinaryProtocolFactoryDefault())
	conn.client = hiveserver.NewTCLIServiceClient(&abortableClient{TClient: conn.client.Client_(), conn: conn})

	openSession := hiveserver.NewTOpenSessionReq()
	openSession.ClientProtocol = hiveserver.TProtocolVersion_HIVE_CLI_SERVICE_PROTOCOL_V6
	openSession.Configuration = configuration.HiveConfiguration
	openSession.Username = &configuration.Username
	openSession.Password = &configuration.Password

	// In http mode the session stays open in the server if the context interrupts the request, because its ID is lost.
	// So it goes on without the caller. In binary mode the socket is closed, and that also closes the session.
	var response *hiveserver.TOpenSessionResp
	var openErr error
	var connected atomic.Bool // Only in http mode, in binary mode it already is
	opening = true
	go func() {
		defer close(opened)
		requestCtx, stop := withGracePeriod(ctx, closeSessionTimeout)
		defer stop()
		requestCtx = httptrace.WithClientTrace(requestCtx, &httptrace.ClientTrace{
			GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
		})
		response, openErr = conn.client.OpenSession(requestCtx, openSession)
		if openErr == nil && success(safeStatus(response.GetStatus())) {
			conn.sessionHandle = response.SessionHandle
		}
	}()
	select {
	case <-opened:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if openErr != nil {
		var netErr net.Error
		if conn.httpClient != nil && !connected.Load() && errors.As(openErr, &netErr) && netErr.Timeout() {
			openErr = retryableError{openErr} // It took too long, but nothing has been sent yet
		}
		return nil, openErr
	}
	if !success(safeStatus(response.GetStatus())) {
		return nil, newStatusError("Error opening the session", response.GetStatus())
	}
	if response.SessionHandle == nil {
		return nil, errors.New("Error opening the session: the server didn't return a session")
	}

	if configuration.Database != "" {
		cursor := conn.cursor()
		cursor.exec(ctx, "USE "+quoteDatabase(configuration.Database))
		err := cursor.Err
		cursor.close(ctx) // Before setting gracePeriod, that would make it wait longer than the context
		if err != nil {
			return nil, err
		}
	}

	// While connecting it's not needed: if the context ends the session is closed, with everything in it
	conn.gracePeriod = closeSessionTimeout
	return conn, nil
}

var plainName = regexp.MustCompile("^[0-9A-Za-z_]+$")

// quoteDatabase quotes a name that could be a keyword, like user, or start with a digit. The ones with other
// characters aren't changed, they can be already quoted or have a catalog.
func quoteDatabase(name string) string {
	if plainName.MatchString(name) {
		return "`" + name + "`"
	}
	return name
}

type cookieDedupTransport struct {
	http.RoundTripper
}

// RoundTrip removes duplicate cookies (cookies with the same name) from the request
// This is a mitigation for the issue where Hive/Impala cookies get duplicated in the response
func (d *cookieDedupTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cookieMap := map[string]string{}
	for _, cookie := range req.Cookies() {
		cookieMap[cookie.Name] = cookie.Value
	}

	req.Header.Set("Cookie", "")

	for key, value := range cookieMap {
		req.AddCookie(&http.Cookie{Name: key, Value: value})
	}

	resp, err := d.RoundTripper.RoundTrip(req)

	return resp, err
}

// CloseIdleConnections is what http.Client.CloseIdleConnections looks for in its transport
func (d *cookieDedupTransport) CloseIdleConnections() {
	if transport, ok := d.RoundTripper.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}

func getHTTPClient(configuration *connectConfiguration) (httpClient *http.Client, protocol string, err error) {
	if configuration.TLSConfig != nil {
		httpClient = &http.Client{
			Timeout: configuration.HttpTimeout,
			Transport: &http.Transport{
				TLSClientConfig:     tlsConfiguration(configuration),
				TLSHandshakeTimeout: configuration.ConnectTimeout,
				DialContext:         configuration.dial,
				DisableKeepAlives:   configuration.DisableKeepAlives,
			},
		}
		protocol = "https"
	} else {
		httpClient = &http.Client{
			Timeout: configuration.HttpTimeout,
			Transport: &http.Transport{
				DialContext:       configuration.dial,
				DisableKeepAlives: configuration.DisableKeepAlives,
			},
		}
		protocol = "http"
	}

	httpClient.Transport = &cookieDedupTransport{httpClient.Transport}

	return
}

// cursor is used for fetching the rows after a query
type cursor struct {
	conn            *connection
	operationHandle *hiveserver.TOperationHandle
	queue           []*hiveserver.TColumn
	response        *hiveserver.TFetchResultsResp
	columnIndex     int
	totalRows       int
	state           int
	newData         bool
	Err             error
	descriptionData [][]string
	modifiedRows    *int64 // How many rows the statement has changed, nil if the server hasn't said it

	// The numbers of the types of the columns, like the 10 of a VARCHAR(10). It's filled with descriptionData.
	typeQualifiers []map[string]*hiveserver.TTypeQualifierValue

	options statementOptions
}

// exec issues a synchronous query.
func (c *cursor) exec(ctx context.Context, query string) {
	c.execute(ctx, query)
}

// execute sends a query to hive for execution with a context
func (c *cursor) execute(ctx context.Context, query string) {
	c.executeSync(ctx, query)
	if c.Err != nil {
		if c.state == _CONTEXT_DONE {
			c.handleDoneContext(ctx)
		}
		return
	}

	c.reportQueryID(ctx)
	if c.isAsync(ctx) {
		if err := c.waitForCompletion(ctx); err != nil {
			// The caller won't get anything to close, so the operation has to be closed here
			c.resetState(ctx)
			c.Err = err
			c.state = _FINISHED
			return
		}
	}

	// If there is no result set the state is already finished, there is nothing to fetch
	if c.state != _FINISHED {
		c.state = _ASYNC_ENDED
	}
}

func (c *cursor) handleDoneContext(ctx context.Context) {
	originalError := c.Err
	if c.operationHandle != nil {
		c.cancel()
		if c.Err != nil {
			return
		}
	}
	c.resetState(ctx)
	c.Err = originalError
	c.state = _FINISHED
}

// isAsync returns whether the server should reply as soon as a statement starts, instead of when it finishes. It's
// needed if the context can end, to cancel the statement, if there's a timeout for each request, and to report something
// while it runs.
func (c *cursor) isAsync(ctx context.Context) bool {
	return ctx.Done() != nil || c.conn.configuration.SocketTimeout > 0 || c.conn.configuration.HttpTimeout > 0 ||
		c.options.onQueryID != nil || c.options.onLog != nil
}

// withGracePeriod returns a context that ends some time after ctx does, for the requests that ctx shouldn't
// interrupt. stop has to be called when the request finishes. It doesn't cancel the context, that could close
// an http connection that can be reused.
func withGracePeriod(ctx context.Context, period time.Duration) (extended context.Context, stop func() bool) {
	extended, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return extended, context.AfterFunc(ctx, func() { time.AfterFunc(period, cancel) })
}

// executeSync sends a query to hive for execution with a context. The server replies when the query is
// finished, except if it's asynchronous. Then it replies as soon as the query starts and the caller has
// to wait for it. The context doesn't interrupt the request: the reply has the handle that is needed to
// cancel the query, without it the query would run until the end.
func (c *cursor) executeSync(ctx context.Context, query string) {
	c.resetState(ctx)
	if c.Err = ctx.Err(); c.Err != nil {
		return
	}

	c.state = _RUNNING
	executeReq := hiveserver.NewTExecuteStatementReq()
	c.conn.clientMu.Lock()
	executeReq.SessionHandle = c.conn.sessionHandle
	executeReq.Statement = query
	executeReq.ConfOverlay = c.options.settings
	executeReq.RunAsync = c.isAsync(ctx)
	if deadline, ok := ctx.Deadline(); ok && c.conn.configuration.ServerTimeout {
		// In seconds, rounded up: 0 is without a limit
		executeReq.QueryTimeout = max(1, int64(math.Ceil(time.Until(deadline).Seconds())))
	}
	var responseExecute *hiveserver.TExecuteStatementResp = nil

	requestCtx, stop := withGracePeriod(ctx, c.conn.gracePeriod)
	responseExecute, c.Err = c.conn.client.ExecuteStatement(requestCtx, executeReq)
	stop()
	c.conn.clientMu.Unlock()

	if c.Err != nil && requestCtx.Err() != nil {
		c.Err = ctx.Err()
	}
	if c.Err != nil {
		if strings.Contains(c.Err.Error(), "context deadline exceeded") {
			c.state = _CONTEXT_DONE
			if responseExecute == nil {
				c.state = _ERROR
			} else if responseExecute != nil {
				// We may need this to cancel the operation
				c.operationHandle = responseExecute.OperationHandle
			}
		}
		return
	}
	if !success(safeStatus(responseExecute.GetStatus())) {
		c.Err = newStatusError("Error while executing query", responseExecute.GetStatus())
		if sessionIsLost(responseExecute.GetStatus()) {
			// The statement hasn't been executed, with this error database/sql repeats it in another connection
			c.Err = fmt.Errorf("%w (%w)", c.Err, driver.ErrBadConn)
		}
		return
	}
	if responseExecute.OperationHandle == nil {
		c.Err = errors.New("Error while executing query: the server didn't return an operation")
		return
	}

	c.operationHandle = responseExecute.OperationHandle
	if !responseExecute.OperationHandle.HasResultSet {
		c.state = _FINISHED
	}
}

// waitForCompletion waits until the operation is finished. HiveServer2 doesn't reply to a synchronous
// request until then, but other servers like Impala reply as soon as the operation is started.
// If the context ends before, it cancels the operation and returns the error of the context.
func (c *cursor) waitForCompletion(ctx context.Context) error {
	for {
		statusRequest := hiveserver.NewTGetOperationStatusReq()
		statusRequest.OperationHandle = c.operationHandle
		requestCtx, stop := c.conn.requestContext(ctx)
		c.conn.clientMu.Lock()
		response, err := c.conn.client.GetOperationStatus(requestCtx, statusRequest)
		c.conn.clientMu.Unlock()
		stop()
		if err != nil {
			if ctx.Err() != nil {
				c.cancel()
				return ctx.Err()
			}
			return err
		}
		if !success(safeStatus(response.GetStatus())) {
			return newStatusError("Error getting the status of the operation", response.GetStatus())
		}
		if response.GetHasResultSet() && !c.operationHandle.HasResultSet {
			c.operationHandle.HasResultSet = true
			c.state = _ASYNC_ENDED
		}
		c.modifiedRows = response.NumModifiedRows
		c.reportLogs(ctx, !isRunning(response.OperationState))
		if response.OperationState == nil {
			return nil
		}

		switch *response.OperationState {
		case hiveserver.TOperationState_ERROR_STATE, hiveserver.TOperationState_CANCELED_STATE,
			hiveserver.TOperationState_CLOSED_STATE, hiveserver.TOperationState_TIMEDOUT_STATE:
			err := HiveError{
				Message:   response.GetErrorMessage(),
				ErrorCode: int(response.GetErrorCode()),
				SQLState:  response.GetSqlState(),
				text: fmt.Sprintf("Error while executing query: %s SqlState:%s ErrorCode:%d ErrorMessage:%s",
					response.OperationState, response.GetSqlState(), response.GetErrorCode(), response.GetErrorMessage()),
			}
			// Kyuubi says that it was canceled
			deadline, ok := ctx.Deadline()
			expired := ok && !time.Now().Before(deadline) && *response.OperationState == hiveserver.TOperationState_CANCELED_STATE
			if expired || *response.OperationState == hiveserver.TOperationState_TIMEDOUT_STATE {
				// The message of the server is empty
				return fmt.Errorf("%w (%w)", err, context.DeadlineExceeded)
			}
			return err
		}
		if !isRunning(response.OperationState) {
			return nil
		}

		c.conn.pause(ctx)
		if ctx.Err() != nil {
			c.cancel()
			return ctx.Err()
		}
	}
}

// isRunning returns whether a statement hasn't finished. If the server doesn't say the state, it has.
func isRunning(state *hiveserver.TOperationState) bool {
	return state != nil && (*state == hiveserver.TOperationState_INITIALIZED_STATE ||
		*state == hiveserver.TOperationState_PENDING_STATE || *state == hiveserver.TOperationState_RUNNING_STATE)
}

func success(status *hiveserver.TStatus) bool {
	statusCode := status.GetStatusCode()
	return statusCode == hiveserver.TStatusCode_SUCCESS_STATUS || statusCode == hiveserver.TStatusCode_SUCCESS_WITH_INFO_STATUS
}

func (c *cursor) fetchIfEmpty(ctx context.Context) {
	c.Err = nil
	if c.totalRows == c.columnIndex {
		c.queue = nil
		if !c.hasMore(ctx) {
			// print stack trace
			c.Err = errors.New("No more rows are left")
			return
		}
		if c.Err != nil {
			return
		}
	}
}

// rowMap returns one row as a map. Advances the cursor one
func (c *cursor) rowMap(ctx context.Context) map[string]interface{} {
	c.Err = nil
	c.fetchIfEmpty(ctx)
	if c.Err != nil {
		return nil
	}

	d := c.description(ctx)
	if c.Err != nil || len(d) != len(c.queue) {
		return nil
	}
	m := make(map[string]interface{}, len(c.queue))
	for i := 0; i < len(c.queue); i++ {
		columnName := d[i][0]
		columnType := d[i][1]
		if columnType == "BOOLEAN_TYPE" {
			if isNull(c.queue[i].BoolVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].BoolVal.Values[c.columnIndex]
			}
		} else if columnType == "TINYINT_TYPE" {
			if isNull(c.queue[i].ByteVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].ByteVal.Values[c.columnIndex]
			}
		} else if columnType == "SMALLINT_TYPE" {
			if isNull(c.queue[i].I16Val.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].I16Val.Values[c.columnIndex]
			}
		} else if columnType == "INT_TYPE" {
			if isNull(c.queue[i].I32Val.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].I32Val.Values[c.columnIndex]
			}
		} else if columnType == "BIGINT_TYPE" {
			if isNull(c.queue[i].I64Val.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].I64Val.Values[c.columnIndex]
			}
		} else if columnType == "FLOAT_TYPE" {
			if isNull(c.queue[i].DoubleVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].DoubleVal.Values[c.columnIndex]
			}
		} else if columnType == "DOUBLE_TYPE" {
			if isNull(c.queue[i].DoubleVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].DoubleVal.Values[c.columnIndex]
			}
		} else if columnType == "STRING_TYPE" || columnType == "VARCHAR_TYPE" || columnType == "CHAR_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "TIMESTAMP_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "DATE_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "BINARY_TYPE" {
			if isNull(c.queue[i].BinaryVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].BinaryVal.Values[c.columnIndex]
			}
		} else if columnType == "ARRAY_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "MAP_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "STRUCT_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "UNION_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if columnType == "DECIMAL_TYPE" {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				m[columnName] = nil
			} else {
				m[columnName] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		}
	}
	if len(m) != len(d) {
		log.Printf("Some columns have the same name as per the description: %v, this makes it impossible to get the values using the RowMap API, please use the FetchOne API", d)
	}
	c.columnIndex++
	return m
}

func (c *cursor) fetchOneDriver(ctx context.Context, dests []driver.Value) {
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
			if isNull(c.queue[i].BinaryVal.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = c.queue[i].BinaryVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetByteVal() {
			if isNull(c.queue[i].ByteVal.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = int64(c.queue[i].ByteVal.Values[c.columnIndex])
			}
		} else if c.queue[i].IsSetI16Val() {
			if isNull(c.queue[i].I16Val.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = int64(c.queue[i].I16Val.Values[c.columnIndex])
			}
		} else if c.queue[i].IsSetI32Val() {
			if isNull(c.queue[i].I32Val.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = int64(c.queue[i].I32Val.Values[c.columnIndex])
			}
		} else if c.queue[i].IsSetI64Val() {
			if isNull(c.queue[i].I64Val.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = c.queue[i].I64Val.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetStringVal() {
			if isNull(c.queue[i].StringVal.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = c.queue[i].StringVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetDoubleVal() {
			if isNull(c.queue[i].DoubleVal.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = c.queue[i].DoubleVal.Values[c.columnIndex]
			}
		} else if c.queue[i].IsSetBoolVal() {
			if isNull(c.queue[i].BoolVal.Nulls, c.columnIndex) {
				dests[i] = nil
			} else {
				dests[i] = c.queue[i].BoolVal.Values[c.columnIndex]
			}
		} else {
			c.Err = errors.Errorf("Empty column %v", c.queue[i])
			return
		}
	}
	c.columnIndex++
}

// fetchOne returns one row and advances the cursor one
func (c *cursor) fetchOne(ctx context.Context, dests ...interface{}) {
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
}

func isNull(nulls []byte, position int) bool {
	index := position / 8
	if len(nulls) > index {
		b := nulls[index]
		return (b & (1 << (uint)(position%8))) != 0
	}
	return false
}

// description return a map with the names of the columns and their types
// must be called after a FetchResult request
// a context should be added here but seems to be ignored by thrift
func (c *cursor) description(ctx context.Context) [][]string {
	if c.descriptionData != nil {
		return c.descriptionData
	}
	if c.operationHandle == nil {
		c.Err = errors.Errorf("Description can only be called after after a Poll or after an async request")
		return nil
	}

	metaRequest := hiveserver.NewTGetResultSetMetadataReq()
	metaRequest.OperationHandle = c.operationHandle
	requestCtx, stop := c.conn.requestContext(ctx)
	c.conn.clientMu.Lock()
	metaResponse, err := c.conn.client.GetResultSetMetadata(requestCtx, metaRequest)
	c.conn.clientMu.Unlock()
	stop()
	if err != nil {
		c.Err = err
		if requestCtx.Err() != nil {
			c.Err = ctx.Err()
		}
		return nil
	}
	if !success(safeStatus(metaResponse.GetStatus())) {
		c.Err = newStatusError("Error getting the columns", metaResponse.GetStatus())
		return nil
	}
	if metaResponse.Schema == nil {
		c.Err = errors.New("Error getting the columns: the server didn't return a schema")
		return nil
	}
	m := make([][]string, len(metaResponse.Schema.Columns))
	c.typeQualifiers = make([]map[string]*hiveserver.TTypeQualifierValue, len(m))
	for i, column := range metaResponse.Schema.Columns {
		m[i] = []string{column.ColumnName, ""}
		for _, typeDesc := range column.TypeDesc.Types {
			if typeDesc.PrimitiveEntry != nil {
				m[i][1] = typeDesc.PrimitiveEntry.Type.String()
				if qualifiers := typeDesc.PrimitiveEntry.TypeQualifiers; qualifiers != nil {
					c.typeQualifiers[i] = qualifiers.Qualifiers
				}
			}
		}
	}
	c.descriptionData = m
	return m
}

// hasMore returns whether more rows can be fetched from the server
func (c *cursor) hasMore(ctx context.Context) bool {
	c.Err = nil
	if c.response == nil && c.state != _FINISHED {
		c.Err = c.pollUntilData(ctx, 1)
		return c.state != _FINISHED || c.totalRows != c.columnIndex
	}
	// *c.response.HasMoreRows is always false in Hive, even if there are more rows,
	// so another roundtrip has to be done to know if all of them have been fetched
	if c.totalRows == c.columnIndex && c.state != _FINISHED {
		c.Err = c.pollUntilData(ctx, 1)
	}

	return c.state != _FINISHED || c.totalRows != c.columnIndex
}

func (c *cursor) error() error {
	return c.Err
}

func (c *cursor) pollUntilData(ctx context.Context, n int) (err error) {
	rowsAvailable := make(chan error)
	var stopLock sync.Mutex
	var done = false
	go func() {
		defer close(rowsAvailable)
		for true {
			stopLock.Lock()
			if done {
				stopLock.Unlock()
				rowsAvailable <- nil
				return
			}
			stopLock.Unlock()

			fetchRequest := hiveserver.NewTFetchResultsReq()
			fetchRequest.OperationHandle = c.operationHandle
			fetchRequest.Orientation = hiveserver.TFetchOrientation_FETCH_NEXT
			requestCtx, stop := c.conn.requestContext(ctx)
			c.conn.clientMu.Lock()
			fetchRequest.MaxRows = c.conn.configuration.FetchSize
			responseFetch, err := c.conn.client.FetchResults(requestCtx, fetchRequest)
			c.conn.clientMu.Unlock()
			stop()
			if err != nil {
				rowsAvailable <- err
				return
			}
			c.response = responseFetch

			if safeStatus(responseFetch.GetStatus()).GetStatusCode() == hiveserver.TStatusCode_STILL_EXECUTING_STATUS {
				// Impala sends it, without results, if the query needs more time
				c.conn.pause(ctx)
				continue
			}
			if !success(safeStatus(responseFetch.GetStatus())) {
				rowsAvailable <- newStatusError("Error fetching the results", responseFetch.GetStatus())
				return
			}
			err = c.parseResults(responseFetch)
			if err != nil {
				rowsAvailable <- err
				return
			}

			if c.totalRows > 0 || c.state == _FINISHED {
				rowsAvailable <- nil
				return
			}
			// There are no rows yet but the server says there will be
			c.conn.pause(ctx)
		}
	}()

	select {
	case err = <-rowsAvailable:
	case <-ctx.Done():
		stopLock.Lock()
		done = true
		stopLock.Unlock()
		select {
		// Wait for goroutine to finish
		case <-rowsAvailable:
		}
		err = ctx.Err()
	}

	if err != nil {
		return err
	}

	if c.state != _FINISHED && len(c.queue) < n {
		return errors.Errorf("Only %d rows where received", len(c.queue))
	}
	return nil
}

// cancel cancels the current operation
func (c *cursor) cancel() {
	c.Err = nil
	cancelRequest := hiveserver.NewTCancelOperationReq()
	cancelRequest.OperationHandle = c.operationHandle
	var responseCancel *hiveserver.TCancelOperationResp
	ctx, stop := context.WithTimeout(context.Background(), closeSessionTimeout)
	defer stop()
	c.conn.clientMu.Lock()
	responseCancel, c.Err = c.conn.client.CancelOperation(ctx, cancelRequest)
	c.conn.clientMu.Unlock()
	if c.Err != nil {
		return
	}
	if !success(safeStatus(responseCancel.GetStatus())) {
		c.Err = newStatusError("Error cancelling the operation", responseCancel.GetStatus())
	}
}

// close closes the cursor
func (c *cursor) close(ctx context.Context) {
	c.Err = c.resetState(ctx)
}

func (c *cursor) resetState(ctx context.Context) error {
	c.response = nil
	c.Err = nil
	c.queue = nil
	c.columnIndex = 0
	c.totalRows = 0
	c.state = _NONE
	c.descriptionData = nil
	c.newData = false
	if c.operationHandle != nil {
		closeRequest := hiveserver.NewTCloseOperationReq()
		closeRequest.OperationHandle = c.operationHandle

		// The operation has to be closed also when the context is over
		requestCtx, stop := withGracePeriod(ctx, c.conn.gracePeriod)
		defer stop()
		c.conn.clientMu.Lock()
		responseClose, err := c.conn.client.CloseOperation(requestCtx, closeRequest)
		c.conn.clientMu.Unlock()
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

func (c *cursor) parseResults(response *hiveserver.TFetchResultsResp) (err error) {
	if response.Results == nil {
		return errors.New("Error fetching the results: the server didn't return any")
	}
	c.queue = response.Results.GetColumns()
	c.columnIndex = 0
	c.totalRows = 0
	// Spark doesn't send any columns if the statement doesn't return anything, like a CREATE TABLE. If there
	// are rows without columns it's still an error, they are in an old format that isn't supported.
	if len(c.queue) > 0 || len(response.Results.Rows) > 0 {
		c.totalRows, err = getTotalRows(c.queue)
	}
	c.newData = c.totalRows > 0
	if !c.newData && !response.GetHasMoreRows() {
		c.state = _FINISHED
	}
	return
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

// sessionIsLost returns whether the server doesn't know the session, because it has expired or the server has restarted
func sessionIsLost(status *hiveserver.TStatus) bool {
	status = safeStatus(status)
	message := status.GetErrorMessage()
	return status.StatusCode == hiveserver.TStatusCode_INVALID_HANDLE_STATUS ||
		strings.HasPrefix(message, "Invalid SessionHandle") || // Hive and Spark
		strings.HasPrefix(message, "Invalid session id") || strings.HasPrefix(message, "Client session expired") // Impala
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

// cursor creates a cursor from a connection
func (c *connection) cursor() *cursor {
	return &cursor{
		conn: c,
	}
}

// abortWhenDone closes the socket if the context is done before stop is called. Thrift ignores the
// context when it's using a socket so this is the only way of interrupting it. In http mode the
// requests already honor the context. Same as in context.AfterFunc, stop returns false if it was
// too late to stop it.
func (c *connection) abortWhenDone(ctx context.Context) (stop func() bool) {
	return context.AfterFunc(ctx, c.closeSocket)
}

// closeSocket closes the socket without notifying the server. In http mode it does nothing.
func (c *connection) closeSocket() {
	if tlsConn, ok := c.netConn.(*tls.Conn); ok {
		// Closing the TLS connection would try to notify the server
		tlsConn.NetConn().Close()
	} else if c.netConn != nil {
		c.netConn.Close()
	}
}

// abortableClient interrupts the requests in binary mode when their context ends, and marks the connections that
// can't be used after a request. In binary mode it's when the reply hasn't been read completely, because what's left
// would be read as the reply to the next request. In http mode each reply is separate, it's when the server rejects
// the connection, and also when the reply to a statement is lost: the statement may be running, and without its handle
// only closing the session stops it.
type abortableClient struct {
	thrift.TClient
	conn *connection
}

func (c *abortableClient) Call(ctx context.Context, method string, args, result thrift.TStruct) (thrift.ResponseMeta, error) {
	stop := c.conn.abortWhenDone(ctx)
	meta, err := c.TClient.Call(ctx, method, args, result)
	interrupted := !stop()
	if c.conn.netConn == nil {
		if isRejection(err) || (method == "ExecuteStatement" && err != nil && !isReply(err)) {
			c.conn.broken.Store(true)
		}
	} else if interrupted || (err != nil && !isReply(err)) {
		c.conn.broken.Store(true)
		c.conn.closeSocket()
	}
	return meta, err
}

// isReply returns whether an error is what the server replied to the request
func isReply(err error) bool {
	var exception thrift.TApplicationException
	if !errors.As(err, &exception) {
		return false
	}
	switch exception.TypeId() {
	case thrift.WRONG_METHOD_NAME, thrift.BAD_SEQUENCE_ID, thrift.INVALID_MESSAGE_TYPE_EXCEPTION:
		// It was the reply to another request
		return false
	}
	return true
}

// isRejection returns whether an error in http mode will be the same for all the requests of the connection. After
// a restart Hive replies with a 500, because the cookie of the connection was signed by the previous process.
// Others can be temporary, like the ones of a proxy, and they don't close the session.
func isRejection(err error) bool {
	return err != nil && (strings.HasSuffix(err.Error(), "HTTP Response code: 401") || strings.HasSuffix(err.Error(), "HTTP Response code: 500"))
}

// requestContext returns the context for a request whose reply isn't needed if ctx ends. In http mode it's ctx. In
// binary mode interrupting a request breaks the connection, so first the server has some time to reply.
// stop has to be called when the request finishes.
func (c *connection) requestContext(ctx context.Context) (requestCtx context.Context, stop func() bool) {
	if c.netConn == nil {
		return ctx, func() bool { return true }
	}
	return withGracePeriod(ctx, c.gracePeriod)
}

// pause waits before asking the server again, or until the context ends.
func (c *connection) pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(c.configuration.PollIntervalInMillis) * time.Millisecond):
	}
}

// ping checks that the server replies and that it hasn't lost the session. The JDBC driver uses the same request.
func (c *connection) ping(ctx context.Context) error {
	request := hiveserver.NewTGetInfoReq()
	request.SessionHandle = c.sessionHandle
	request.InfoType = hiveserver.TGetInfoType_CLI_DBMS_NAME
	c.clientMu.Lock()
	response, err := c.client.GetInfo(ctx, request)
	c.clientMu.Unlock()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isReply(err) {
			return nil
		}
		return err
	}
	if sessionIsLost(response.GetStatus()) {
		return fmt.Errorf("%w (%w)", newStatusError("Error checking the connection", response.GetStatus()), driver.ErrBadConn)
	}
	return nil
}

// close closes the session and releases the resources of the connection
func (c *connection) close() error {
	return c.closeWithTimeout(closeSessionTimeout)
}

func (c *connection) closeWithTimeout(timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stop := c.abortWhenDone(ctx)
	defer stop()

	var sessionErr, transportErr error
	if c.sessionHandle != nil {
		sessionErr = c.closeSession(ctx)
	}
	if c.transport != nil {
		transportErr = c.transport.Close()
	} else if c.netConn != nil {
		transportErr = c.netConn.Close()
	}
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	if sessionErr != nil {
		return sessionErr
	}
	return transportErr
}

func (c *connection) closeSession(ctx context.Context) error {
	closeRequest := hiveserver.NewTCloseSessionReq()
	closeRequest.SessionHandle = c.sessionHandle
	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	response, err := c.client.CloseSession(ctx, closeRequest)
	if err != nil {
		return err
	}
	if !success(safeStatus(response.GetStatus())) {
		return newStatusError("Error closing the session", response.GetStatus())
	}
	return nil
}

// getTlsConfiguration returns a tls.Config with the provided certificate and key
func getTlsConfiguration(sslPemPath, sslKeyPath string) (tlsConfig *tls.Config, err error) {
	cert, err := tls.LoadX509KeyPair(sslPemPath, sslKeyPath)
	if err != nil {
		return nil, err
	}
	tlsConfig = &tls.Config{
		Certificates:       []tls.Certificate{cert},
		InsecureSkipVerify: true,
	}
	return tlsConfig, nil
}

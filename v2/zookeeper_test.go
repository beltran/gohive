package gohive

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/beltran/gohive/v2/hiveserver"
	"github.com/go-zookeeper/zk"
)

// fakeZookeeper is an in-process ZooKeeper. For each path it has the names of the servers with their data.
type fakeZookeeper map[string]map[string]string

// serve returns the address of the server. It only supports what the driver needs. At the end of the test all of its
// connections have to be closed.
func (z fakeZookeeper) serve(t *testing.T) string {
	t.Helper()
	const getData, getChildren, noNode = 4, 12, int32(-101)
	stat := [68]byte{} // The details of a path
	listener := acceptEach(t, func(conn net.Conn) {
		defer conn.Close()
		if readZookeeper(conn) == nil {
			return
		}
		writeZookeeper(conn, int32(0), int32(1000), int64(1), make([]byte, 16)) // Version, timeout, session and password
		for {
			request := readZookeeper(conn)
			if request == nil {
				return
			}
			id, operation := int32(binary.BigEndian.Uint32(request)), int32(binary.BigEndian.Uint32(request[4:]))
			header := []any{id, int64(1)}
			if operation != getChildren && operation != getData {
				writeZookeeper(conn, append(header, int32(0))...)
				continue
			}
			path := string(request[12 : 12+binary.BigEndian.Uint32(request[8:])])
			parent, name := path[:strings.LastIndex(path, "/")], path[strings.LastIndex(path, "/")+1:]
			servers, ok := z[path]
			data, hasData := z[parent][name]
			if operation == getData && hasData && data != "stopped" {
				writeZookeeper(conn, append(header, int32(0), []byte(data), stat)...)
			} else if operation == getData || !ok {
				writeZookeeper(conn, append(header, noNode)...)
			} else {
				reply := append(header, int32(0), int32(len(servers)))
				for server := range servers {
					reply = append(reply, []byte(server))
				}
				writeZookeeper(conn, append(reply, stat)...)
			}
		}
	})
	t.Cleanup(func() { expectClosedSockets(t, listener) })
	return listener.Addr().String()
}

// serveNothing returns a server that never replies.
func serveNothing(t *testing.T) *trackingListener {
	t.Helper()
	listener := acceptEach(t, func(conn net.Conn) {
		io.Copy(io.Discard, conn)
		conn.Close()
	})
	t.Cleanup(func() { expectClosedSockets(t, listener) })
	return listener
}

// acceptEach calls fn with each connection to a new address.
func acceptEach(t *testing.T, fn func(net.Conn)) *trackingListener {
	t.Helper()
	listener := newTrackingListener(t, "127.0.0.1:0")
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go fn(conn)
		}
	}()
	return listener
}

// readZookeeper returns nil if the client has closed the connection.
func readZookeeper(conn net.Conn) []byte {
	size := make([]byte, 4)
	if _, err := io.ReadFull(conn, size); err != nil {
		return nil
	}
	message := make([]byte, binary.BigEndian.Uint32(size))
	if _, err := io.ReadFull(conn, message); err != nil {
		return nil
	}
	return message
}

func writeZookeeper(conn net.Conn, fields ...any) {
	message := make([]byte, 4)
	for _, field := range fields {
		if text, ok := field.([]byte); ok {
			message = binary.BigEndian.AppendUint32(message, uint32(len(text)))
		}
		message, _ = binary.Append(message, binary.BigEndian, field)
	}
	binary.BigEndian.PutUint32(message, uint32(len(message)-4))
	conn.Write(message)
}

// closedPort returns a port where nothing is listening.
func closedPort(t *testing.T) int {
	listener := newTrackingListener(t, "127.0.0.1:0")
	listener.Close()
	return listener.port()
}

func TestZooKeeper(t *testing.T) {
	hive := &fakeHive{}
	binaryPort, httpPort, closed := hive.serveBinary(t, "127.0.0.1:0").port(), hive.serveHTTP(t, nil).port(), closedPort(t)
	node := func(port int) string {
		return fmt.Sprintf("serverUri=127.0.0.1:%d;version=3.1.3;sequence=0000000001", port)
	}
	const noSASL = ";hive.server2.authentication=NOSASL"
	onlyBinary := fmt.Sprintf("hive.server2.transport.mode=binary;hive.server2.thrift.port=%d", binaryPort) + noSASL
	onlyHTTP := fmt.Sprintf("hive.server2.thrift.bind.host=127.0.0.1;hive.server2.transport.mode=http;"+
		"hive.server2.thrift.http.port=%d;hive.server2.thrift.http.path=cliservice;hive.server2.authentication=NONE", httpPort)
	address := fakeZookeeper{
		"/hiveserver2": {node(binaryPort): fmt.Sprintf("hive.server2.thrift.bind.host=127.0.0.1;hive.server2.thrift.port=%d", binaryPort) + noSASL},
		"/http":        {node(httpPort): onlyHTTP},
		"/binary":      {node(binaryPort): onlyBinary},
		"/both":        {node(httpPort): onlyHTTP, node(binaryPort): onlyBinary},
		"/several": {
			node(closed):     node(closed) + noSASL,
			node(binaryPort): node(binaryPort) + noSASL,
			"leader":         "",
			"gone":           "stopped",
		},
		"/closed": {node(closed): ""},
		"/empty":  {},
		"/a/b":    {node(binaryPort): "x=y" + noSASL},
	}.serve(t)

	for _, options := range []string{"", "&zooKeeperNamespace=hiveserver2", "&zooKeeperNamespace=http", "&zooKeeperNamespace=several", "&zooKeeperNamespace=/a/b",
		"&zooKeeperNamespace=both", "&zooKeeperNamespace=both&transport=binary", "&zooKeeperNamespace=both&transport=http&auth=NONE"} {
		t.Run("connects "+options, func(t *testing.T) {
			// It isn't in the first address
			db := openDB(t, fmt.Sprintf("hive://user:pass@127.0.0.1:%d,%s/default?serviceDiscoveryMode=zooKeeper", closed, address)+options)
			db.SetMaxIdleConns(0) // To connect each time
			for range 5 {
				if err := db.Ping(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	for expected, config := range map[string]Config{
		"gohive connect: none of the 1 servers in ZooKeeper can be reached, the last error: dial tcp": {ZooKeeperNamespace: "closed"},
		`gohive connect: there aren't any servers in the namespace "empty" of ZooKeeper`:              {ZooKeeperNamespace: "empty"},
		`gohive connect: there aren't any http servers in the namespace "binary" of ZooKeeper`:        {ZooKeeperNamespace: "binary", TransportMode: "http"},
		`gohive connect: the namespace "missing" isn't in ZooKeeper`:                                  {ZooKeeperNamespace: "missing"},
	} {
		t.Run(config.ZooKeeperNamespace, func(t *testing.T) {
			config.ZooKeeper = []string{address}
			db := OpenDB(config)
			defer db.Close()
			expectError(t, db.Ping(), expected)
		})
	}
}

// The first connection to ZooKeeper fails, and the others work.
func TestZooKeeperFailures(t *testing.T) {
	hive := (&fakeHive{}).serveBinary(t, "127.0.0.1:0").port()
	good := fakeZookeeper{"/hiveserver2": {fmt.Sprintf("serverUri=127.0.0.1:%d", hive): ""}}.serve(t)
	for name, test := range map[string]struct {
		first        string
		expected     string
		again, other bool // Whether trying again and another address solve it
	}{
		"refuses": {fmt.Sprintf("127.0.0.1:%d", closedPort(t)), "connection refused", true, true},
		"closes":  {acceptEach(t, func(conn net.Conn) { conn.Close() }).Addr().String(), " closed the connection (zk: ", true, true},
		"silent":  {serveNothing(t).Addr().String(), " didn't reply in 500ms", true, true},
		"empty":   {fakeZookeeper{"/hiveserver2": {}}.serve(t), "there aren't any servers", true, false},
		"missing": {fakeZookeeper{}.serve(t), "isn't in ZooKeeper", false, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			connect := func(addresses, retries int) (err error) {
				first := true
				within(t, 5*time.Second, func() {
					var conn io.Closer
					conn, err = NewConnector(Config{
						ZooKeeper:            slices.Repeat([]string{good}, addresses),
						Auth:                 "NOSASL",
						ConnectTimeout:       500 * time.Millisecond,
						ConnectRetries:       retries,
						ConnectRetryInterval: time.Millisecond,
						DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
							if first {
								first, address = false, test.first
							}
							return (&net.Dialer{}).DialContext(ctx, network, address)
						},
					}).Connect(context.Background())
					if err == nil {
						conn.Close()
					}
				})
				return err
			}
			expectError(t, connect(1, 0), test.expected)
			if err := connect(1, 1); (err == nil) != test.again {
				t.Errorf("trying again: %v", err)
			}
			if err := connect(2, 0); (err == nil) != test.other {
				t.Errorf("with another address: %v", err)
			}
		})
	}
}

// One that is down can't take all the time, because there may be others.
func TestTimeoutOfEachServer(t *testing.T) {
	for _, test := range []struct {
		servers           int
		timeout, expected time.Duration
	}{
		{1, 0, 5 * time.Second},
		{2, 0, 5 * time.Second},
		{2, time.Minute, time.Minute},
	} {
		servers := map[string]string{}
		for i := range test.servers {
			servers[fmt.Sprintf("serverUri=hs2:%d", 10000+i)] = ""
		}
		zookeeper := fakeZookeeper{"/hiveserver2": servers}.serve(t)
		var timeouts []time.Duration
		_, err := NewConnector(Config{
			ZooKeeper:      []string{zookeeper},
			ConnectTimeout: test.timeout,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				if address == zookeeper {
					return (&net.Dialer{}).DialContext(ctx, network, address)
				}
				var timeout time.Duration
				if deadline, ok := ctx.Deadline(); ok {
					timeout = time.Until(deadline).Round(time.Second)
				}
				timeouts = append(timeouts, timeout)
				return nil, errors.New("it's down")
			},
		}).Connect(context.Background())
		expectError(t, err, fmt.Sprintf("none of the %d servers in ZooKeeper can be reached, the last error: it's down", test.servers))
		if !slices.Equal(timeouts, slices.Repeat([]time.Duration{test.expected}, test.servers)) {
			t.Errorf("%+v: got %v", test, timeouts)
		}
	}
}

// What the server rejects isn't sent to the others, a wrong password could lock the account.
func TestZooKeeperRejected(t *testing.T) {
	servers := map[string]string{}
	var rejected atomic.Int32
	for range 3 {
		port := (&fakeHive{onOpenSession: func(resp *hiveserver.TOpenSessionResp) {
			rejected.Add(1)
			resp.Status, resp.SessionHandle = errorStatus("wrong password"), nil
		}}).serveBinary(t, "127.0.0.1:0").port()
		servers[fmt.Sprintf("serverUri=127.0.0.1:%d", port)] = ""
	}
	db := OpenDB(Config{ZooKeeper: []string{fakeZookeeper{"/hiveserver2": servers}.serve(t)}, Auth: "NOSASL", ConnectRetries: 5})
	defer db.Close()
	expectError(t, db.Ping(), "wrong password")
	if rejected.Load() != 1 {
		t.Errorf("it was sent %d times", rejected.Load())
	}
}

func TestZooKeeperCannotBeReached(t *testing.T) {
	for address, expected := range map[string]error{
		fmt.Sprintf("127.0.0.1:%d", closedPort(t)): syscall.ECONNREFUSED,
		serveNothing(t).Addr().String():            context.DeadlineExceeded,
	} {
		db := OpenDB(Config{ZooKeeper: []string{address}})
		defer db.Close()
		timeout := 5 * time.Second
		if expected == context.DeadlineExceeded {
			timeout = 100 * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		within(t, 4*time.Second, func() {
			if err := db.PingContext(ctx); !errors.Is(err, expected) {
				t.Errorf("got error %v, want %v", err, expected)
			}
		})
	}
}

// The names are only resolved by DialContext, that also opens the connections to ZooKeeper.
func TestZooKeeperDialContext(t *testing.T) {
	hive := (&fakeHive{}).serveBinary(t, "127.0.0.1:0").Addr().String()
	zookeeper := fakeZookeeper{"/hiveserver2": {"serverUri=hs2.internal:10000": ""}}.serve(t)
	db := OpenDB(Config{
		ZooKeeper: []string{"zk.internal"},
		Auth:      "NOSASL",
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			real, ok := map[string]string{"zk.internal:2181": zookeeper, "hs2.internal:10000": hive}[address]
			if !ok {
				return nil, fmt.Errorf("unexpected address %s", address)
			}
			return (&net.Dialer{}).DialContext(ctx, network, real)
		},
	})
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Error(err)
	}
}

func TestPublishedConfiguration(t *testing.T) {
	const node = "serverUri=host:10000;version=3.1.3;sequence=0000000001"
	for _, test := range []struct {
		config     Config
		node, data string
		expected   Config
	}{
		{Config{}, node, "", Config{Host: "host", Port: 10000}},
		{Config{}, node, "host:10000", Config{Host: "host", Port: 10000}},
		{Config{}, "0000000001", "host:10000", Config{Host: "host", Port: 10000}},
		{Config{}, "serverUri=[::1]:10000", "", Config{Host: "[::1]", Port: 10000}},
		{Config{}, node, "hive.server2.thrift.bind.host=other;hive.server2.thrift.port=5;hive.server2.thrift.http.port=6;" +
			"hive.server2.transport.mode=all;hive.server2.use.SSL=true;hive.server2.authentication=LDAP", Config{Host: "other", Port: 5, SSL: true}},
		{Config{}, node, "hive.server2.transport.mode=binary", Config{Host: "host", Port: 10000}},
		{Config{}, node, "hive.server2.transport.mode=HTTP", Config{Host: "host", Port: 10000, TransportMode: "http"}},
		{Config{}, node, "hive.server2.transport.mode=http;hive.server2.thrift.port=5;hive.server2.thrift.http.port=6;hive.server2.thrift.http.path=path",
			Config{Host: "host", Port: 6, TransportMode: "http", HTTPPath: "path"}},
		{Config{TransportMode: "http", HTTPPath: "mine"}, node, "hive.server2.transport.mode=all;hive.server2.thrift.port=5;hive.server2.thrift.http.port=6;hive.server2.thrift.http.path=path",
			Config{Host: "host", Port: 6, TransportMode: "http", HTTPPath: "mine"}},
		{Config{TransportMode: "http"}, node, "", Config{Host: "host", Port: 10000, TransportMode: "http"}},
		{Config{}, node, "hive.server2.authentication=KERBEROS;hive.server2.authentication.kerberos.principal=hs2/_HOST@EXAMPLE.COM",
			Config{Host: "host", Port: 10000, Auth: "KERBEROS", Service: "hs2"}},
		{Config{Auth: "NONE", Service: "mine", SSL: true}, node, "hive.server2.authentication=nosasl;hive.server2.use.SSL=false;hive.server2.authentication.kerberos.principal=hs2/_HOST@EXAMPLE.COM",
			Config{Host: "host", Port: 10000, Auth: "NONE", Service: "mine", SSL: true}},
	} {
		if got, ok := test.config.withPublished(test.node, test.data); !ok || !reflect.DeepEqual(got, test.expected) {
			t.Errorf("%s %s: got %+v, want %+v", test.node, test.data, got, test.expected)
		}
	}
	for _, name := range []string{"", "leader", "serverUri=", "serverUri=host", "serverUri=host:", "serverUri=:10000", "serverUri=host:port"} {
		if got, ok := (Config{}).withPublished(name, ""); ok {
			t.Errorf("%q isn't an address: %+v", name, got)
		}
	}
	for transport, data := range map[string]string{
		"http":   "hive.server2.transport.mode=binary;hive.server2.thrift.port=10009", // Kyuubi, also if it has http
		"binary": "hive.server2.transport.mode=http;hive.server2.thrift.http.port=10001",
	} {
		if got, ok := (Config{TransportMode: transport}).withPublished(node, data); ok {
			t.Errorf("it doesn't have %s: %+v", transport, got)
		}
	}
}

func TestZooKeeperDSN(t *testing.T) {
	const discovery = "/db?serviceDiscoveryMode=zooKeeper"
	for text, want := range map[string]DSN{
		"zk1:2181,zk2:2181" + discovery: {ZooKeeper: []string{"zk1:2181", "zk2:2181"}},
		"zk1,zk2" + discovery + "&zooKeeperNamespace=kyuubi&auth=LDAP&transport=http&service=impala": {
			ZooKeeper: []string{"zk1", "zk2"}, ZooKeeperNamespace: "kyuubi", Auth: "LDAP", TransportMode: "http", Service: "impala"},
		"zk1,zk2:5,[::1],[::1]:5,[fe80::1%25eth0]:5" + discovery: {ZooKeeper: []string{"zk1", "zk2:5", "[::1]", "[::1]:5", "[fe80::1%eth0]:5"}},
		"host:5/db?serviceDiscoveryMode=none":                    {Host: "host", Port: 5, Auth: "NONE", TransportMode: "binary", Service: "hive"},
	} {
		want.Username, want.Password, want.Database, want.HiveConfiguration = "user", "pass", "db", map[string]string{}
		got, err := ParseDSN("hive://user:pass@" + text)
		if err != nil || !reflect.DeepEqual(*got, want) {
			t.Errorf("%s: got %+v, want %+v, error: %v", text, got, want, err)
		}
	}
	// The commas are only special after the last @
	for _, text := range []string{"user:p@s,s@host:5/db", "user:p@s,s@host:5/db?a=b,c@d"} {
		if got, err := ParseDSN("hive://" + text); err != nil || got.Password != "p@s,s" || got.Host != "host" || got.Port != 5 {
			t.Errorf("%s: got %+v, error: %v", text, got, err)
		}
	}
	for text, expected := range map[string]string{
		"user:pass@zk1:2181,zk2:2181/db":                      "several addresses are only supported with serviceDiscoveryMode=zooKeeper",
		"user:pass@zk1:2181,zk2:2181/db?ssl=true":             "several addresses are only supported with serviceDiscoveryMode=zooKeeper",
		"user:pass@" + discovery:                              "the address of ZooKeeper is empty",
		"user:pass@zk1:2181," + discovery:                     "the address of ZooKeeper is empty",
		"user:pass@zk1:2181,zk2:port" + discovery:             `invalid port ":port" after host`,
		"user:pa%ss@zk1:2181,zk2:2181" + discovery:            `can't parse "hive://user:xxxxx@zk1:2181,zk2:2181/db`,
		"user:pa/ss@zk1:2181,zk2:2181" + discovery:            `can't parse "hive://user:xxxxx@zk1:2181,zk2:2181/db`,
		"user:pass@zk/db?serviceDiscoveryMode=zooKeeperHA":    `invalid serviceDiscoveryMode "zooKeeperHA"`,
		"user:pass@zk1,zk2/db?serviceDiscoveryMode=something": `invalid serviceDiscoveryMode "something"`,
	} {
		_, err := ParseDSN("hive://" + text)
		expectError(t, err, expected)
		if err != nil && (strings.Contains(err.Error(), "pass@") || strings.Contains(err.Error(), "ss@")) {
			t.Errorf("the error has the password: %v", err)
		}
	}
}

func TestIsNetworkError(t *testing.T) {
	inURL := func(err error) error { return &url.Error{Op: "Post", URL: "http://host", Err: err} }
	for _, test := range []struct {
		err      error
		expected bool
	}{
		{&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, true},
		{inURL(&net.OpError{Op: "read", Err: syscall.ECONNRESET}), true},
		{&net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host"}}, true},
		{fmt.Errorf("connecting: %w", retryableError{errors.New("ssh: rejected")}), true},
		{retryableError{context.DeadlineExceeded}, true},
		{&net.OpError{Op: "dial", Err: os.ErrDeadlineExceeded}, true},
		{fmt.Errorf("reading: %w", io.EOF), true},
		{io.ErrUnexpectedEOF, true},
		{&net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, false}, // It may be opening the session
		{inURL(context.DeadlineExceeded), false},
		{&net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")}, false},
		{&net.OpError{Op: "local error", Err: errors.New("tls: bad record MAC")}, false},
		{inURL(errors.New("x509: certificate signed by unknown authority")), false},
		{HiveError{Message: "wrong password"}, false},
		{errors.New("HTTP Response code: 401"), false},
		{zk.ErrNoNode, false},
	} {
		if got := isNetworkError(test.err); got != test.expected {
			t.Errorf("%v: got %v", test.err, got)
		}
	}
}

func TestConnectRetries(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		for name, test := range map[string]struct {
			failures, retries, attempts int
			err                         error
		}{
			"by default":  {1, 0, 1, syscall.ECONNREFUSED},
			"not enough":  {5, 2, 3, syscall.ECONNREFUSED},
			"enough":      {2, 2, 3, nil},
			"none needed": {0, 2, 1, nil},
		} {
			t.Run(transport+" "+name, func(t *testing.T) {
				hive := &fakeHive{}
				config := Config{Host: "127.0.0.1", TransportMode: transport, ConnectRetries: test.retries, ConnectRetryInterval: time.Millisecond}
				if transport == "http" {
					config.Port = hive.serveHTTP(t, nil).port()
				} else {
					config.Port, config.Auth = hive.serveBinary(t, "127.0.0.1:0").port(), "NOSASL"
				}
				attempts := 0
				config.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					if attempts++; attempts <= test.failures {
						return nil, syscall.ECONNREFUSED
					}
					return (&net.Dialer{}).DialContext(ctx, network, address)
				}
				conn, err := NewConnector(config).Connect(context.Background())
				if !errors.Is(err, test.err) || attempts != test.attempts {
					t.Errorf("got %d attempts, want %d, error: %v", attempts, test.attempts, err)
				}
				if conn != nil {
					conn.Close()
				}
			})
		}
	}
}

// The server may be opening a session, so another login could open another one.
func TestSlowLoginIsNotRepeated(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		hive := &fakeHive{onOpenSession: func(*hiveserver.TOpenSessionResp) { time.Sleep(400 * time.Millisecond) }}
		listener, config := hive.serveBinary(t, "127.0.0.1:0"), Config{Auth: "NOSASL", SocketTimeout: 200 * time.Millisecond}
		if transport == "http" {
			listener, config = hive.serveHTTP(t, nil), Config{HTTPTimeout: 200 * time.Millisecond}
		}
		config.Host, config.Port, config.TransportMode = "127.0.0.1", listener.port(), transport
		config.ConnectRetries, config.ConnectRetryInterval = 3, time.Millisecond
		_, err := NewConnector(config).Connect(context.Background())
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Errorf("%s: it should be a timeout: %v", transport, err)
		}
		if accepted, _ := listener.counts(); accepted != 1 {
			t.Errorf("%s: it connected %d times", transport, accepted)
		}
	}
}

// Before the TLS handshake ends nothing has been sent.
func TestSlowHandshakeIsRepeated(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for name, config := range map[string]Config{
		"binary":                {TransportMode: "binary", ConnectTimeout: timeout},
		"http":                  {TransportMode: "http", ConnectTimeout: timeout},
		"http with HTTPTimeout": {TransportMode: "http", HTTPTimeout: timeout},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			silent := serveNothing(t)
			config.Host, config.Port, config.SSL = "127.0.0.1", silent.port(), true
			config.ConnectRetries, config.ConnectRetryInterval = 2, time.Millisecond
			_, err := NewConnector(config).Connect(context.Background())
			var netErr net.Error
			if !errors.As(err, &netErr) || !netErr.Timeout() {
				t.Errorf("it should be a timeout: %v", err)
			}
			if accepted, _ := silent.counts(); accepted != 3 {
				t.Errorf("it connected %d times", accepted)
			}
		})
	}
}

func TestConnectRetryInterval(t *testing.T) {
	db := openDB(t, fmt.Sprintf("hive://127.0.0.1:%d/default?connectRetries=2&connectRetryInterval=100ms", closedPort(t)))
	start := time.Now()
	if err := db.Ping(); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("got error %v, want %v", err, syscall.ECONNREFUSED)
	}
	if took := time.Since(start); took < 200*time.Millisecond || took > 900*time.Millisecond { // By default it's one second
		t.Errorf("it should wait twice, it took %v", took)
	}
}

func TestContextEndsBetweenRetries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	// The default interval is one second
	within(t, 900*time.Millisecond, func() {
		_, err := NewConnector(Config{Host: "127.0.0.1", Port: closedPort(t), ConnectRetries: 100}).Connect(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("it should have both errors: %v", err)
		}
	})
}

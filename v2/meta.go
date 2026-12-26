package gohive

import (
	"context"
	"fmt"
	"net"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/v2/hive_metastore"
)

type HiveMetastoreClient struct {
	transport thrift.TTransport
	Client    *hive_metastore.ThriftHiveMetastoreClient
	server    string
	port      int
}

type MetastoreConnectConfiguration struct {
	TransportMode string
	Username      string
	Password      string
	MaxSize       uint32 // Maximum size in bytes of a message, 16384000 by default. NOSASL doesn't have one
}

func NewMetastoreConnectConfiguration() *MetastoreConnectConfiguration {
	return &MetastoreConnectConfiguration{
		TransportMode: "binary",
		Username:      "",
		Password:      "",
	}
}

// metastoreCaller interrupts the requests to the metastore some time after their context ends
type metastoreCaller struct {
	abortableClient
}

func (c *metastoreCaller) Call(ctx context.Context, method string, args, result thrift.TStruct) (thrift.ResponseMeta, error) {
	requestCtx, stop := c.conn.requestContext(ctx)
	defer stop()
	meta, err := c.abortableClient.Call(requestCtx, method, args, result)
	if err != nil && requestCtx.Err() != nil {
		err = ctx.Err()
	}
	return meta, err
}

// dialError is the same as the error of thrift when it can't open a socket
type dialError struct {
	thrift.TTransportException
}

func (dialError) TypeId() int     { return thrift.NOT_OPEN }
func (e dialError) Unwrap() error { return e.Err() }

// Open connection to the metastore. ConnectToMetastoreContext can be interrupted.
func ConnectToMetastore(host string, port int, auth string, configuration *MetastoreConnectConfiguration) (client *HiveMetastoreClient, err error) {
	return ConnectToMetastoreContext(context.Background(), host, port, auth, configuration)
}

// ConnectToMetastoreContext opens a connection to the metastore. If ctx ends before it's open it returns its error.
//
// The requests of the client also honor their context. If it ends, the metastore has 10 more seconds to reply. After
// that the request returns the error of the context and the connection is closed, so a new client is needed.
func ConnectToMetastoreContext(ctx context.Context, host string, port int, auth string, configuration *MetastoreConnectConfiguration) (client *HiveMetastoreClient, err error) {
	if configuration == nil {
		configuration = NewMetastoreConnectConfiguration()
	}
	if configuration.TransportMode != "binary" {
		return nil, fmt.Errorf("unrecognized transport mode %q", configuration.TransportMode)
	}

	maxSize := configuration.MaxSize
	if maxSize == 0 {
		maxSize = defaultMaxLength
	}

	netConn, err := (&net.Dialer{}).DialContext(ctx, "tcp", joinHostPort(host, port))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, dialError{thrift.NewTTransportExceptionFromError(err)}
	}
	conn := &connection{netConn: netConn, gracePeriod: closeSessionTimeout}
	stop := conn.abortWhenDone(ctx)
	defer func() {
		if !stop() {
			client, err = nil, ctx.Err()
		}
		if err != nil {
			netConn.Close()
		}
	}()

	socket := thrift.NewTSocketFromConnConf(netConn, nil)
	var transport thrift.TTransport
	switch auth {
	case "KERBEROS":
		saslConfiguration := map[string]string{"service": "hive", "javax.security.sasl.qop": auth, "javax.security.sasl.server.authentication": "true"}
		transport, err = NewTSaslTransport(socket, host, "GSSAPI", saslConfiguration, maxSize)
	case "NONE":
		var username, password string
		username, password, err = fillCredentials(&configuration.Username, &configuration.Password)
		if err != nil {
			return nil, err
		}
		saslConfiguration := map[string]string{"username": username, "password": password}
		transport, err = NewTSaslTransport(socket, host, "PLAIN", saslConfiguration, maxSize)
	case "NOSASL":
		transport = thrift.NewTBufferedTransport(socket, 4096)
	default:
		err = fmt.Errorf("unrecognized auth %q", auth)
	}
	if err != nil {
		return nil, err
	}

	protocolFactory := thrift.NewTBinaryProtocolFactoryDefault()
	iprot := protocolFactory.GetProtocol(transport)
	oprot := protocolFactory.GetProtocol(transport)
	c := hive_metastore.NewThriftHiveMetastoreClient(&metastoreCaller{abortableClient{TClient: thrift.NewTStandardClient(iprot, oprot), conn: conn}})
	if !transport.IsOpen() {
		if err = transport.Open(); err != nil {
			return nil, err
		}
	}
	return &HiveMetastoreClient{
		transport: transport,
		Client:    c,
		server:    host,
		port:      port,
	}, nil
}

func (c *HiveMetastoreClient) Close() {
	c.transport.Close()
}

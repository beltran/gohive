package gohive

import (
	"fmt"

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

// Open connection to the metastore.
func ConnectToMetastore(host string, port int, auth string, configuration *MetastoreConnectConfiguration) (client *HiveMetastoreClient, err error) {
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

	socket := thrift.NewTSocketConf(joinHostPort(host, port), nil)
	if err = socket.Open(); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			socket.Close()
		}
	}()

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
	c := hive_metastore.NewThriftHiveMetastoreClient(thrift.NewTStandardClient(iprot, oprot))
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

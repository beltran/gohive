package gohive

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net"
	"os"
	"time"
)

// Config holds everything needed to connect to Hive/Impala via gohive v2.
type Config struct {
	Host              string
	Port              int
	Auth              string // "NONE" (default), "KERBEROS", "NOSASL", etc.
	Username          string
	Password          string
	Database          string
	TransportMode     string // "binary" or "http"
	HTTPPath          string
	Service           string // Kerberos service name
	TLSConfig         *tls.Config
	SSLCertFile       string
	SSLKeyFile        string
	SSLCAFile         string
	SSLInsecureSkip   bool
	HiveConfiguration map[string]string
	FetchSize         int64  // How many rows to get in each request, 1000 by default
	MaxSize           uint32 // Maximum size in bytes of a message in binary mode, 16384000 by default. NOSASL doesn't have one

	// SSL turns on TLS. The other options that start with SSL also do it, so it's only needed if none of them is set.
	SSL bool

	// ParseTime makes the DATE and TIMESTAMP columns time.Time, instead of string.
	ParseTime bool
	// Loc is the time zone of the dates and timestamps of the server, UTC by default. It's used to read the columns with
	// ParseTime, and to write the time.Time parameters.
	Loc *time.Location

	// ConnectTimeout is how long opening a connection can take, including TLS. By default only the context limits it, and
	// with ZooKeeper it's 5 s for each address.
	ConnectTimeout time.Duration
	// SocketTimeout is how long the server can take to reply to a request in binary mode. There's no limit by default. A
	// statement can take longer, because the driver asks if it has finished with other requests.
	SocketTimeout time.Duration
	// HTTPTimeout is the same as SocketTimeout, in http mode.
	HTTPTimeout time.Duration
	// PollInterval is how often the driver asks if a statement has finished, 200 ms by default.
	PollInterval time.Duration
	// DialContext opens the connections, for example through a proxy. By default it's the one of net.Dialer.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)

	// ZooKeeper are the addresses of a ZooKeeper where the servers are registered, like "zk1.example.com:2181". If it's
	// set, Host and Port are ignored and each connection goes to one of its servers, chosen at random. What the servers
	// publish is used for these options if they aren't set: Auth, TransportMode, HTTPPath, Service and SSL. The servers
	// that don't have the TransportMode are ignored.
	ZooKeeper []string
	// ZooKeeperNamespace is hive.server2.zookeeper.namespace, "hiveserver2" by default.
	ZooKeeperNamespace string

	// ConnectRetries is how many times to try again if a connection can't be opened because of the network, or because
	// there aren't any servers in ZooKeeper, 0 by default. What the server rejects isn't tried again, for example a wrong
	// password, and neither is a login that it takes too long to reply to.
	ConnectRetries int
	// ConnectRetryInterval is how long to wait between them, 1 s by default.
	ConnectRetryInterval time.Duration

	// ServerTimeout sends the time that the context has left with each statement, for the server to stop it even if the
	// program can't cancel it. Flink rejects the statements with a limit.
	ServerTimeout bool
}

const defaultConnectRetryInterval = time.Second

var _ driver.Connector = (*HiveConnector)(nil)

// HiveConnector implements driver.Connector using gohive v2 under the hood.
type HiveConnector struct {
	cfg Config
}

// NewConnector creates a new HiveConnector with the given config.
func NewConnector(cfg Config) *HiveConnector {
	return &HiveConnector{cfg: cfg}
}

// OpenDB is a convenience that returns a *sql.DB ready for use with GORM.
func OpenDB(cfg Config) *sql.DB {
	return sql.OpenDB(NewConnector(cfg))
}

// Connect establishes a new connection using gohive v2.
func (c *HiveConnector) Connect(ctx context.Context) (driver.Conn, error) {
	// Before connecting, to not retry it
	tlsConfig, err := c.cfg.tlsConfig()
	if err != nil {
		return nil, err
	}
	cfg := c.cfg
	cfg.TLSConfig = tlsConfig
	conn, err := cfg.open(ctx)
	if err != nil {
		return nil, fmt.Errorf("gohive connect: %w", err)
	}
	return &sqlConnection{conn: conn}, nil
}

// open returns a new connection. It tries again as many times as ConnectRetries.
func (cfg Config) open(ctx context.Context) (*connection, error) {
	interval := defaultConnectRetryInterval
	if cfg.ConnectRetryInterval > 0 {
		interval = cfg.ConnectRetryInterval
	}
	for retry := 0; ; retry++ {
		conn, err := cfg.openOnce(ctx)
		if err == nil || retry >= cfg.ConnectRetries || ctx.Err() != nil || !isNetworkError(err) {
			return conn, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%w (%w)", ctx.Err(), err)
		case <-time.After(interval):
		}
	}
}

// openOnce returns a connection to the server, or to the first one of ZooKeeper that can be reached.
func (cfg Config) openOnce(ctx context.Context) (conn *connection, err error) {
	servers := []Config{cfg}
	if len(cfg.ZooKeeper) > 0 {
		if cfg.ConnectTimeout <= 0 {
			cfg.ConnectTimeout = zookeeperConnectTimeout
		}
		if servers, err = cfg.discover(ctx); err != nil {
			return nil, err
		}
	}
	for _, server := range servers {
		var configuration *connectConfiguration
		if configuration, err = server.connectConfiguration(); err != nil {
			return nil, err
		}
		conn, err = connect(ctx, server.Host, server.Port, cmp.Or(server.Auth, defaultAuth), configuration)
		if err == nil || ctx.Err() != nil || !isNetworkError(err) {
			return conn, err
		}
	}
	if len(cfg.ZooKeeper) > 0 {
		return nil, fmt.Errorf("none of the %d servers in ZooKeeper can be reached, the last error: %w", len(servers), err)
	}
	return nil, err
}

// connectConfiguration returns the configuration with the default of the options that aren't set.
func (cfg Config) connectConfiguration() (*connectConfiguration, error) {
	connCfg := newConnectConfiguration()
	connCfg.Username = cfg.Username
	connCfg.Password = cfg.Password
	connCfg.Database = cfg.Database
	connCfg.HiveConfiguration = cfg.HiveConfiguration
	connCfg.Service = cmp.Or(cfg.Service, "hive")
	connCfg.TransportMode = cmp.Or(cfg.TransportMode, connCfg.TransportMode)
	connCfg.HTTPPath = cmp.Or(cfg.HTTPPath, connCfg.HTTPPath)
	if cfg.FetchSize > 0 {
		connCfg.FetchSize = cfg.FetchSize
	}
	connCfg.MaxSize = cmp.Or(cfg.MaxSize, connCfg.MaxSize)
	connCfg.ParseTime = cfg.ParseTime
	connCfg.Loc = cmp.Or(cfg.Loc, connCfg.Loc)
	connCfg.ConnectTimeout = cfg.ConnectTimeout
	connCfg.SocketTimeout = cfg.SocketTimeout
	connCfg.HttpTimeout = cfg.HTTPTimeout
	if cfg.PollInterval > 0 {
		connCfg.PollIntervalInMillis = max(1, int(cfg.PollInterval.Milliseconds()))
	}
	connCfg.DialContext = cfg.DialContext
	connCfg.ServerTimeout = cfg.ServerTimeout

	var err error
	connCfg.TLSConfig, err = cfg.tlsConfig()
	return connCfg, err
}

// tlsConfig returns the TLS configuration to use, nil if TLS isn't configured.
func (cfg Config) tlsConfig() (*tls.Config, error) {
	if cfg.TLSConfig != nil {
		return cfg.TLSConfig, nil
	}
	if (cfg.SSLCertFile == "") != (cfg.SSLKeyFile == "") {
		return nil, fmt.Errorf("failed to configure SSL: both the certificate and the key are needed")
	}
	if cfg.SSLCertFile == "" && cfg.SSLCAFile == "" && !cfg.SSLInsecureSkip && !cfg.SSL {
		return nil, nil
	}

	tlsConfig := &tls.Config{}
	if cfg.SSLCertFile != "" {
		var err error
		tlsConfig, err = getTlsConfiguration(cfg.SSLCertFile, cfg.SSLKeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to configure SSL: %w", err)
		}
	}
	if cfg.SSLCAFile != "" {
		caPEM, err := os.ReadFile(cfg.SSLCAFile)
		if err != nil {
			return nil, fmt.Errorf("invalid ca path: %s (%w)", cfg.SSLCAFile, err)
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("invalid certification %q", cfg.SSLCAFile)
		}
	}
	tlsConfig.InsecureSkipVerify = cfg.SSLInsecureSkip
	return tlsConfig, nil
}

// Driver returns a placeholder driver (unused by sql.OpenDB).
func (c *HiveConnector) Driver() driver.Driver {
	return &Driver{}
}

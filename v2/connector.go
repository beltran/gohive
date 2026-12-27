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

	// ConnectTimeout is how long opening a connection can take, including TLS. By default only the context limits it.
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

	// ServerTimeout sends the time that the context has left with each statement, for the server to stop it even if the
	// program can't cancel it. Flink rejects the statements with a limit.
	ServerTimeout bool
}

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
	connCfg, err := c.cfg.connectConfiguration()
	if err != nil {
		return nil, err
	}

	auth := c.cfg.Auth
	if auth == "" {
		auth = defaultAuth
	}

	conn, err := connect(ctx, c.cfg.Host, c.cfg.Port, auth, connCfg)
	if err != nil {
		return nil, fmt.Errorf("gohive connect: %w", err)
	}
	return &sqlConnection{conn: conn}, nil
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

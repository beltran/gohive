package gohive

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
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
	connCfg := newConnectConfiguration()
	connCfg.Username = c.cfg.Username
	connCfg.Password = c.cfg.Password
	connCfg.Database = c.cfg.Database
	if c.cfg.TransportMode != "" {
		connCfg.TransportMode = c.cfg.TransportMode
	}
	if c.cfg.HTTPPath != "" {
		connCfg.HTTPPath = c.cfg.HTTPPath
	}
	connCfg.Service = c.cfg.Service
	if connCfg.Service == "" {
		connCfg.Service = "hive"
	}
	connCfg.HiveConfiguration = c.cfg.HiveConfiguration
	connCfg.setSizes(c.cfg.FetchSize, c.cfg.MaxSize)

	tlsConfig, err := c.cfg.tlsConfig()
	if err != nil {
		return nil, err
	}
	connCfg.TLSConfig = tlsConfig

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

// tlsConfig returns the TLS configuration to use, nil if TLS isn't configured.
func (cfg Config) tlsConfig() (*tls.Config, error) {
	if cfg.TLSConfig != nil {
		return cfg.TLSConfig, nil
	}
	if (cfg.SSLCertFile == "") != (cfg.SSLKeyFile == "") {
		return nil, fmt.Errorf("failed to configure SSL: both the certificate and the key are needed")
	}
	if cfg.SSLCertFile == "" && cfg.SSLCAFile == "" && !cfg.SSLInsecureSkip {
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

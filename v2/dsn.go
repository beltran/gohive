package gohive

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// defaultAuth is the default of hive.server2.authentication in Hive
const defaultAuth = "NONE"

// DSN represents a parsed Data Source Name
type DSN struct {
	Username          string
	Password          string
	Host              string
	Port              int
	Database          string
	Auth              string
	TransportMode     string
	Service           string
	SSLCertFile       string
	SSLKeyFile        string
	SSLInsecureSkip   bool
	HiveConfiguration map[string]string
	HTTPPath          string
	FetchSize         int64  // 0 if it isn't set
	MaxSize           uint32 // 0 if it isn't set
	SSL               bool
	SSLCAFile         string
	ParseTime         bool
	Loc               *time.Location // nil if it isn't set
	ConnectTimeout    time.Duration  // This and the next ones are 0 if they aren't set
	SocketTimeout     time.Duration
	HTTPTimeout       time.Duration
	PollInterval      time.Duration
	// ZooKeeper has the addresses of the DSN if serviceDiscoveryMode is zooKeeper. Then Host and Port are empty, and also
	// Auth, TransportMode and Service if they aren't in the DSN.
	ZooKeeper            []string
	ZooKeeperNamespace   string
	ConnectRetries       int
	ConnectRetryInterval time.Duration // 0 if it isn't set
	ServerTimeout        bool
}

// parseError explains why a DSN can't be parsed. The error of url.Parse has the password, so it's removed from the
// DSN and parsed again. It can have any character, so everything until the last @ could be part of it.
func parseError(dsn string, err error) error {
	const scheme = "hive://"
	end := strings.LastIndex(dsn, "@")
	if end < len(scheme) {
		return err
	}
	username, _, hasPassword := strings.Cut(dsn[len(scheme):end], ":")
	if !hasPassword {
		return err
	}
	dsn = scheme + username + ":xxxxx" + dsn[end:]
	if _, err := parseURLs(dsn); err != nil {
		return err
	}
	return fmt.Errorf("can't parse %q. The special characters of the password have to be percent-encoded, url.UserPassword does it", dsn)
}

// parseURLs returns the DSN with each one of its addresses. They are parsed one by one because Go 1.26.0 doesn't accept
// more than one with a port.
func parseURLs(dsn string) (urls []*url.URL, err error) {
	start, end := len("hive://"), len(dsn)
	if i := strings.IndexAny(dsn[start:], "/?#"); i >= 0 {
		end = start + i
	}
	start += strings.LastIndex(dsn[start:end], "@") + 1
	for _, address := range strings.Split(dsn[start:end], ",") {
		u, err := url.Parse(dsn[:start] + address + dsn[end:])
		if err != nil {
			return nil, err
		}
		urls = append(urls, u)
	}
	return urls, nil
}

// ParseDSN parses a DSN string into a DSN struct
func ParseDSN(dsn string) (*DSN, error) {
	// Check if the DSN starts with "hive://"
	if !strings.HasPrefix(dsn, "hive://") {
		return nil, fmt.Errorf("DSN must start with 'hive://'")
	}

	// Do NOT remove the "hive://" prefix; let url.Parse handle it
	urls, err := parseURLs(dsn)
	if err != nil {
		return nil, fmt.Errorf("invalid DSN format: %v", parseError(dsn, err))
	}
	u := urls[0]

	// Create a new DSN struct
	parsedDSN := &DSN{
		Database:          strings.TrimPrefix(u.Path, "/"),
		Auth:              defaultAuth,
		TransportMode:     "binary", // Default transport mode
		Service:           "hive",   // Default service
		HiveConfiguration: make(map[string]string),
	}

	// Parse username and password if present
	if u.User != nil {
		parsedDSN.Username = u.User.Username()
		if password, ok := u.User.Password(); ok {
			parsedDSN.Password = password
		}
	}

	// Parse host and port
	parsedDSN.Host = u.Hostname()
	if portStr := u.Port(); portStr != "" {
		port, err := strconv.Atoi(portStr)
		if err != nil {
			return nil, fmt.Errorf("invalid port number: %v", err)
		}
		parsedDSN.Port = port
	} else {
		parsedDSN.Port = 10000 // Default port
	}

	// Parse query parameters
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil && strings.Contains(strings.ToLower(u.RawQuery), "ssl") {
		// The options that can't be read are ignored, but without these ones the password would be sent in plain text
		return nil, fmt.Errorf("invalid options: %w", err)
	}
	switch mode := query.Get("serviceDiscoveryMode"); strings.ToLower(mode) {
	case "", "none":
		if len(urls) > 1 {
			return nil, fmt.Errorf("several addresses are only supported with serviceDiscoveryMode=zooKeeper")
		}
	case "zookeeper":
		for _, u := range urls {
			if u.Host == "" {
				return nil, fmt.Errorf("the address of ZooKeeper is empty")
			}
			parsedDSN.ZooKeeper = append(parsedDSN.ZooKeeper, u.Host)
		}
		parsedDSN.ZooKeeperNamespace = query.Get("zooKeeperNamespace")
		// The servers say these ones
		parsedDSN.Host, parsedDSN.Port, parsedDSN.Auth, parsedDSN.TransportMode, parsedDSN.Service = "", 0, "", "", ""
	default:
		return nil, fmt.Errorf("invalid serviceDiscoveryMode %q: only zooKeeper is supported", mode)
	}
	if retries := query.Get("connectRetries"); retries != "" {
		parsedDSN.ConnectRetries, err = strconv.Atoi(retries)
		if err != nil || parsedDSN.ConnectRetries < 0 {
			return nil, fmt.Errorf("invalid connectRetries %q: it has to be a number", retries)
		}
	}
	if serverTimeout := query.Get("serverTimeout"); serverTimeout != "" {
		parsedDSN.ServerTimeout, err = strconv.ParseBool(serverTimeout)
		if err != nil {
			return nil, fmt.Errorf("invalid serverTimeout %q: it has to be true or false", serverTimeout)
		}
	}
	if auth := query.Get("auth"); auth != "" {
		parsedDSN.Auth = auth
	}
	if transport := query.Get("transport"); transport != "" {
		parsedDSN.TransportMode = transport
	}
	if service := query.Get("service"); service != "" {
		parsedDSN.Service = service
	}
	if httpPath := query.Get("httpPath"); httpPath != "" {
		parsedDSN.HTTPPath = httpPath
	}
	if query.Has("ssl") { // Also without a value, to not connect without TLS by mistake
		parsedDSN.SSL, err = strconv.ParseBool(query.Get("ssl"))
		if err != nil {
			return nil, fmt.Errorf("invalid ssl %q: it has to be true or false", query.Get("ssl"))
		}
	}
	if sslCA := query.Get("sslca"); sslCA != "" {
		parsedDSN.SSLCAFile = sslCA
	}
	if sslCert := query.Get("sslcert"); sslCert != "" {
		parsedDSN.SSLCertFile = sslCert
	}
	if sslKey := query.Get("sslkey"); sslKey != "" {
		parsedDSN.SSLKeyFile = sslKey
	}
	if sslInsecureSkip := query.Get("sslinsecureskipverify"); sslInsecureSkip != "" {
		parsedDSN.SSLInsecureSkip, err = strconv.ParseBool(sslInsecureSkip)
		if err != nil {
			return nil, fmt.Errorf("invalid sslinsecureskipverify %q: it has to be true or false", sslInsecureSkip)
		}
	}
	if fetchSize := query.Get("fetchSize"); fetchSize != "" {
		parsedDSN.FetchSize, err = strconv.ParseInt(fetchSize, 10, 64)
		if err != nil || parsedDSN.FetchSize <= 0 {
			return nil, fmt.Errorf("invalid fetchSize %q: it has to be a number of rows", fetchSize)
		}
	}
	if maxSize := query.Get("maxSize"); maxSize != "" {
		size, err := strconv.ParseUint(maxSize, 10, 32)
		if err != nil || size == 0 {
			return nil, fmt.Errorf("invalid maxSize %q: it has to be a number of bytes, up to %d", maxSize, uint32(math.MaxUint32))
		}
		parsedDSN.MaxSize = uint32(size)
	}
	if parseTime := query.Get("parseTime"); parseTime != "" {
		parsedDSN.ParseTime, err = strconv.ParseBool(parseTime)
		if err != nil {
			return nil, fmt.Errorf("invalid parseTime %q: it has to be true or false", parseTime)
		}
	}
	if loc := query.Get("loc"); loc != "" {
		parsedDSN.Loc, err = time.LoadLocation(loc)
		if err != nil {
			return nil, fmt.Errorf("invalid loc %q: %w", loc, err)
		}
	}
	durations := map[string]*time.Duration{
		"connectTimeout": &parsedDSN.ConnectTimeout,
		"socketTimeout":  &parsedDSN.SocketTimeout,
		"httpTimeout":    &parsedDSN.HTTPTimeout,
		"pollInterval":   &parsedDSN.PollInterval,

		"connectRetryInterval": &parsedDSN.ConnectRetryInterval,
	}
	for name, duration := range durations {
		if value := query.Get(name); value != "" {
			*duration, err = time.ParseDuration(value)
			if err != nil || *duration <= 0 {
				return nil, fmt.Errorf("invalid %s %q: it has to be a time with its unit, like 30s", name, value)
			}
		}
	}

	// Collect all other query parameters as Hive configuration properties
	for key, values := range query {
		// Skip standard parameters
		if key == "auth" || key == "transport" || key == "service" ||
			key == "httpPath" || key == "ssl" || key == "sslca" || key == "sslcert" || key == "sslkey" || key == "sslinsecureskipverify" ||
			key == "fetchSize" || key == "maxSize" || key == "parseTime" || key == "loc" ||
			key == "serviceDiscoveryMode" || key == "zooKeeperNamespace" || key == "connectRetries" || key == "serverTimeout" || durations[key] != nil {
			continue
		}
		switch name := strings.ToLower(key); name {
		case "ssl", "sslca", "sslcert", "sslkey", "sslinsecureskipverify":
			// As a setting Hive would ignore it, and the connection wouldn't use TLS
			return nil, fmt.Errorf("invalid option %q: it has to be %s", key, name)
		}
		if len(values) > 0 {
			parsedDSN.HiveConfiguration[key] = values[0]
		}
	}

	// Validate required fields
	if parsedDSN.Database == "" {
		return nil, fmt.Errorf("database name is required")
	}

	return parsedDSN, nil
}

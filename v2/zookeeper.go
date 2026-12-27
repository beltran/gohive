package gohive

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	zookeeperDefaultNamespace = "hiveserver2"
	zookeeperDefaultPort      = 2181
	// zookeeperConnectTimeout is the ConnectTimeout by default for each address, the ones of ZooKeeper and the ones of the
	// servers. One that is down can't take all the time, because there may be others.
	zookeeperConnectTimeout = 5 * time.Second
	// zookeeperSessionTimeout is when ZooKeeper forgets a connection that wasn't closed.
	zookeeperSessionTimeout = 10 * time.Second
)

// discover returns a configuration for each server that is registered in ZooKeeper, in random order.
func (cfg Config) discover(ctx context.Context) ([]Config, error) {
	namespace := cmp.Or(strings.Trim(cfg.ZooKeeperNamespace, "/"), zookeeperDefaultNamespace)
	servers, err := cfg.readZooKeeper(ctx, "/"+namespace)
	if errors.Is(err, zk.ErrNoNode) {
		return nil, fmt.Errorf("the namespace %q isn't in ZooKeeper: %w", namespace, err)
	}
	if err != nil {
		return nil, fmt.Errorf("can't read the servers from ZooKeeper: %w", err)
	}
	var configs []Config
	for name, data := range servers {
		if config, ok := cfg.withPublished(name, data); ok {
			configs = append(configs, config)
		}
	}
	if len(configs) == 0 {
		// They may be restarting
		return nil, retryableError{fmt.Errorf("there aren't any %s in the namespace %q of ZooKeeper",
			strings.TrimSpace(cfg.TransportMode+" servers"), namespace)}
	}
	rand.Shuffle(len(configs), func(i, j int) { configs[i], configs[j] = configs[j], configs[i] })
	return configs, nil
}

// withPublished returns the configuration for a server with what it publishes in ZooKeeper. What the user has set has
// priority, like in the JDBC driver. It isn't ok if there's no address for the transport mode.
//
// The name is like serverUri=host:10000;version=3.1.3;sequence=0000000001. The data are settings in the same format, or
// only the address if hive.server2.zookeeper.publish.configs is false.
func (cfg Config) withPublished(name, data string) (Config, bool) {
	published := map[string]string{}
	for _, setting := range strings.Split(name+";"+data, ";") {
		if key, value, ok := strings.Cut(setting, "="); ok {
			published[strings.TrimSpace(key)] = strings.TrimSpace(value)
		} else if strings.Contains(setting, ":") {
			published["serverUri"] = setting
		}
	}

	mode := strings.ToLower(published["hive.server2.transport.mode"])
	if cfg.TransportMode == "" && mode == "http" {
		cfg.TransportMode = "http"
	}
	cfg.HTTPPath = cmp.Or(cfg.HTTPPath, published["hive.server2.thrift.http.path"])
	if strings.EqualFold(published["hive.server2.use.SSL"], "true") {
		cfg.SSL = true
	}
	if auth := strings.ToUpper(published["hive.server2.authentication"]); cfg.Auth == "" && (auth == "NOSASL" || auth == "KERBEROS") {
		cfg.Auth = auth // The others are all like NONE for the client
	}
	service, _, _ := strings.Cut(published["hive.server2.authentication.kerberos.principal"], "/")
	cfg.Service = cmp.Or(cfg.Service, service)

	transport, portName := "binary", "hive.server2.thrift.port"
	if cfg.TransportMode == "http" {
		transport, portName = "http", "hive.server2.thrift.http.port"
	}
	address := published["serverUri"]
	separator := max(0, strings.LastIndex(address, ":"))
	cfg.Host = cmp.Or(published["hive.server2.thrift.bind.host"], address[:separator])
	port := published[portName]
	if port == "" && (mode == "" || mode == transport) {
		port = strings.TrimPrefix(address[separator:], ":")
	}
	var err error
	cfg.Port, err = strconv.Atoi(port)
	return cfg, err == nil && cfg.Host != ""
}

// readZooKeeper returns the names and the data of the children of a path, from the first address that replies.
func (cfg Config) readZooKeeper(ctx context.Context, path string) (children map[string]string, err error) {
	for _, i := range rand.Perm(len(cfg.ZooKeeper)) {
		children, err = cfg.readZooKeeperFrom(ctx, cfg.ZooKeeper[i], path)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil || !isNetworkError(err) {
			break
		}
	}
	return children, err
}

// readZooKeeperFrom is readZooKeeper with only one address. The client of ZooKeeper connects again forever and it doesn't
// have contexts, so it gets only one connection, that is closed if it takes too long.
func (cfg Config) readZooKeeperFrom(ctx context.Context, address, path string) (map[string]string, error) {
	if _, _, err := net.SplitHostPort(address); err != nil {
		address = joinHostPort(address, zookeeperDefaultPort)
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()
	netConn, err := (&connectConfiguration{DialContext: cfg.DialContext}).dial(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	used := false
	dial := func(string, string, time.Duration) (net.Conn, error) {
		if used {
			return nil, net.ErrClosed
		}
		used = true
		return netConn, nil
	}
	// It resolves the address that it gets, and only the other end of a tunnel may know the name of the real one
	conn, _, err := zk.Connect([]string{"127.0.0.1"}, zookeeperSessionTimeout, zk.WithDialer(dial),
		zk.WithLogger(noLogger{}), zk.WithLogInfo(false))
	if err != nil {
		netConn.Close()
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		netConn.Close()
		conn.Close()
	})
	defer func() {
		if stop() {
			go conn.Close() // It waits for a reply
		}
	}()

	children, err := readChildren(conn, path)
	if ctx.Err() != nil {
		return nil, retryableError{fmt.Errorf("%s didn't reply in %v", address, cfg.ConnectTimeout)}
	}
	if errors.Is(err, zk.ErrNoServer) || errors.Is(err, zk.ErrConnectionClosed) || errors.Is(err, zk.ErrSessionExpired) {
		return nil, retryableError{fmt.Errorf("%s closed the connection (%w)", address, err)}
	}
	return children, err
}

func readChildren(conn *zk.Conn, path string) (map[string]string, error) {
	names, _, err := conn.Children(path)
	if err != nil {
		return nil, err
	}
	children := map[string]string{}
	for _, name := range names {
		data, _, err := conn.Get(path + "/" + name)
		if errors.Is(err, zk.ErrNoNode) {
			continue // The server has stopped in the meantime
		}
		if err != nil {
			return nil, err
		}
		children[name] = string(data)
	}
	return children, nil
}

type noLogger struct{}

func (noLogger) Printf(string, ...any) {}

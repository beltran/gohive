package gohive

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
)

// fakeZookeeper is an in-process Zookeeper with the servers that are registered in each path.
type fakeZookeeper map[string][]string

// serve returns the address of the server. It only supports what the driver needs.
func (z fakeZookeeper) serve(t *testing.T) string {
	const getChildren, noNode = 12, int32(-101)
	listener := newTrackingListener(t, "127.0.0.1:0")
	listener.serve(func(conn net.Conn) {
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
			if operation != getChildren {
				writeZookeeper(conn, append(header, int32(0))...)
				continue
			}
			path := string(request[12 : 12+binary.BigEndian.Uint32(request[8:])])
			servers, ok := z[path]
			if !ok {
				writeZookeeper(conn, append(header, noNode)...)
				continue
			}
			reply := append(header, int32(0), int32(len(servers)))
			for _, server := range servers {
				reply = append(reply, []byte(server))
			}
			writeZookeeper(conn, append(reply, [68]byte{})...) // It ends with the details of the path
		}
	})
	return listener.Addr().String()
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

func TestZookeeper(t *testing.T) {
	hive := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	stopped := newTrackingListener(t, "127.0.0.1:0")
	stopped.Close()
	server := func(port any) string {
		return fmt.Sprintf("serverUri=127.0.0.1:%v;version=3.1.3;sequence=0000000001", port)
	}
	address := fakeZookeeper{
		"/hiveserver2": {server(hive.port())},
		"/several":     {server(stopped.port()), server("wrong"), "leader", server(hive.port())},
		"/stopped":     {server(stopped.port())},
		"/wrong":       {server("wrong")},
		"/empty":       {},
	}.serve(t)
	connect := func(namespace string) (*Connection, error) {
		configuration := hive.configuration()
		configuration.ZookeeperNamespace = namespace
		return ConnectZookeeper(address, hive.auth, configuration)
	}

	for _, namespace := range []string{"", "hiveserver2", "several"} {
		t.Run("connects to "+namespace, func(t *testing.T) {
			conn, err := connect(namespace)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			cursor := conn.Cursor()
			if cursor.Exec(background, "SELECT 1"); cursor.Err != nil {
				t.Error(cursor.Err)
			}
		})
	}
	for namespace, expected := range map[string][]string{
		"stopped": {"all Hive servers", "namespace stopped are unavailable", "connection refused"},
		"wrong":   {"all Hive servers", "namespace wrong are unavailable"},
		"empty":   {"no Hive server is registered", "namespace empty"},
		"missing": {"node does not exist"},
	} {
		t.Run(namespace, func(t *testing.T) {
			_, err := connect(namespace)
			expectError(t, err, expected...)
		})
	}
}

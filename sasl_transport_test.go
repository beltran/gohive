package gohive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
)

func TestSaslTransport(t *testing.T) {
	configuration := map[string]string{
		"username": "jmarhuenda",
	}
	trans, err := NewTSaslTransport(thrift.NewTMemoryBuffer(), "localhost", "PLAIN", configuration, 16384000)
	if err != nil {
		t.Fatal("Error creating transport")
	}
	if trans.IsOpen() {
		t.Fatal("Transport shouldn't be opened yet")
	}
	trans.Open()
	if !trans.IsOpen() {
		t.Fatal("Transport shouldbe opened")
	}
}

func setup() {
	transport_bdata = make([]byte, TRANSPORT_BINARY_DATA_SIZE)
	for i := 0; i < TRANSPORT_BINARY_DATA_SIZE; i++ {
		transport_bdata[i] = byte((i + 'a') % 255)
	}
	transport_header = map[string]string{"key": "User-Agent",
		"value": "Mozilla/5.0 (Windows NT 6.2; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/32.0.1667.0 Safari/537.36"}
}

func TestSaslTransportThrift(t *testing.T) {
	configuration := map[string]string{
		"username": "thriftUsername",
		"password": "thriftPassword",
	}
	setup()

	socket := thrift.NewTMemoryBuffer()
	trans, err := NewTSaslTransport(socket, "localhost", "PLAIN", configuration, 16384000)
	if err != nil {
		t.Fatal(err)
	}
	trans.Open()
	trans.SetMaxLength(1638400)
	socket.Reset()
	TransportTest(t, trans, trans)
	if trans.RemainingBytes() != 0 {
		t.Fatal("Expected 0 remaining bytes but found: ", trans.RemainingBytes())
	}
}

// faultySocket is a socket that fails in one of the calls to it, the first one is 1.
type faultySocket struct {
	replies bytes.Buffer // What the server sends
	open    bool
	calls   int
	fails   int
}

var errFaultySocket = errors.New("faulty socket")

func (s *faultySocket) call() error {
	s.calls++
	if s.calls == s.fails {
		return errFaultySocket
	}
	return nil
}

func (s *faultySocket) Read(buf []byte) (int, error) {
	if err := s.call(); err != nil {
		return 0, err
	}
	return s.replies.Read(buf)
}

func (s *faultySocket) Write(buf []byte) (int, error)   { return len(buf), s.call() }
func (s *faultySocket) Flush(ctx context.Context) error { return s.call() }
func (s *faultySocket) Close() error                    { return nil }
func (s *faultySocket) IsOpen() bool                    { return s.open }
func (s *faultySocket) RemainingBytes() uint64          { return uint64(s.replies.Len()) }

func (s *faultySocket) Open() error {
	s.open = true
	return s.call()
}

// If one of the errors is lost the client keeps waiting, or takes something else for the reply.
func TestSaslTransportErrors(t *testing.T) {
	// exchange sends a request and returns its reply, after a negotiation that needs a second message
	exchange := func(socket *faultySocket, maxLength uint32) (string, error) {
		socket.replies.Write([]byte{OK, 0, 0, 0, 1, '?', COMPLETE, 0, 0, 0, 0})
		socket.replies.WriteString("\x00\x00\x00\x05reply")
		transport, err := NewTSaslTransport(socket, "localhost", "PLAIN", map[string]string{"username": "user", "password": "secret"}, maxLength)
		if err != nil {
			return "", err
		}
		if err := transport.Open(); err != nil {
			return "", err
		}
		if _, err := transport.Write([]byte("request")); err != nil {
			return "", err
		}
		if err := transport.Flush(context.Background()); err != nil {
			return "", err
		}
		reply := make([]byte, 5)
		_, err = io.ReadFull(transport, reply)
		return string(reply), err
	}

	working := &faultySocket{}
	if reply, err := exchange(working, 5); err != nil || reply != "reply" {
		t.Fatalf("got %q, error: %v", reply, err)
	}
	for i := 1; i <= working.calls; i++ {
		if _, err := exchange(&faultySocket{fails: i}, 5); !errors.Is(err, errFaultySocket) {
			t.Errorf("the call %d of %d to the socket failed, but the error is: %v", i, working.calls, err)
		}
	}
	if _, err := exchange(&faultySocket{}, 4); err == nil || !strings.Contains(err.Error(), "MaxSize") {
		t.Errorf("the error should say how to change the maximum: %v", err)
	}
}

const TRANSPORT_BINARY_DATA_SIZE = 4096

var (
	transport_bdata  []byte // test data for writing; same as data
	transport_header map[string]string
)

// Copied from thrift tests
func TransportTest(t *testing.T, writeTrans thrift.TTransport, readTrans thrift.TTransport) {
	buf := make([]byte, TRANSPORT_BINARY_DATA_SIZE)
	if !writeTrans.IsOpen() {
		t.Fatalf("Transport %T not open: %s", writeTrans, writeTrans)
	}
	if !readTrans.IsOpen() {
		t.Fatalf("Transport %T not open: %s", readTrans, readTrans)
	}
	_, err := writeTrans.Write(transport_bdata)
	if err != nil {
		t.Fatalf("Transport %T cannot write binary data of length %d: %s", writeTrans, len(transport_bdata), err)
	}
	err = writeTrans.Flush(context.Background())
	if err != nil {
		t.Fatalf("Transport %T cannot flush write of binary data: %s", writeTrans, err)
	}
	n, err := io.ReadFull(readTrans, buf)
	if err != nil {
		t.Errorf("Transport %T cannot read binary data of length %d: %s", readTrans, TRANSPORT_BINARY_DATA_SIZE, err)
	}
	if n != TRANSPORT_BINARY_DATA_SIZE {
		t.Errorf("Transport %T read only %d instead of %d bytes of binary data", readTrans, n, TRANSPORT_BINARY_DATA_SIZE)
	}
	for k, v := range buf {
		if v != transport_bdata[k] {
			t.Fatalf("Transport %T read %d instead of %d for index %d of binary data 2", readTrans, v, transport_bdata[k], k)
		}
	}
	_, err = writeTrans.Write(transport_bdata)
	if err != nil {
		t.Fatalf("Transport %T cannot write binary data 2 of length %d: %s", writeTrans, len(transport_bdata), err)
	}
	err = writeTrans.Flush(context.Background())
	if err != nil {
		t.Fatalf("Transport %T cannot flush write binary data 2: %s", writeTrans, err)
	}
	buf = make([]byte, TRANSPORT_BINARY_DATA_SIZE)
	read := 1
	for n = 0; n < TRANSPORT_BINARY_DATA_SIZE && read != 0; {
		read, err = readTrans.Read(buf[n:])
		if err != nil {
			t.Errorf("Transport %T cannot read binary data 2 of total length %d from offset %d: %s", readTrans, TRANSPORT_BINARY_DATA_SIZE, n, err)
		}
		n += read
	}
	if n != TRANSPORT_BINARY_DATA_SIZE {
		t.Errorf("Transport %T read only %d instead of %d bytes of binary data 2", readTrans, n, TRANSPORT_BINARY_DATA_SIZE)
	}
	for k, v := range buf {
		if v != transport_bdata[k] {
			t.Fatalf("Transport %T read %d instead of %d for index %d of binary data 2", readTrans, v, transport_bdata[k], k)
		}
	}
}

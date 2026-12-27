//go:build kerberos

package gohive

import (
	"path/filepath"
	"testing"
)

func TestKerberosServerCannotBeReached(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			configuration := NewConnectConfiguration()
			configuration.Service = "hive"
			configuration.TransportMode = transport
			_, err := Connect("127.0.0.1", 1, "KERBEROS", configuration)
			expectError(t, err, "connection refused")
		})
	}
}

func TestKerberosWithoutTicket(t *testing.T) {
	t.Setenv("KRB5CCNAME", filepath.Join(t.TempDir(), "missing"))
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
			listener.transport = transport
			configuration := listener.configuration()
			configuration.Service = "hive"
			_, err := Connect("127.0.0.1", listener.port(), "KERBEROS", configuration)
			expectError(t, err)
			expectClosedSockets(t, listener)
		})
	}
}

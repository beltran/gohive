//go:build kerberos

package gohive

import "testing"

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

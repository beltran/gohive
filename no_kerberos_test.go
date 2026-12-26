//go:build !kerberos

package gohive

import "testing"

func TestKerberosIsNotBuilt(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			configuration := NewConnectConfiguration()
			configuration.Service = "hive"
			configuration.TransportMode = transport
			_, err := Connect("127.0.0.1", listener.port(), "KERBEROS", configuration)
			expectError(t, err, "-tags kerberos")
		})
	}
	t.Run("metastore", func(t *testing.T) {
		_, err := ConnectToMetastore("127.0.0.1", listener.port(), "KERBEROS", NewMetastoreConnectConfiguration())
		expectError(t, err, "-tags kerberos")
	})
	expectClosedSockets(t, listener)
}

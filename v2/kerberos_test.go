//go:build kerberos

package gohive

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestKerberosServerCannotBeReached(t *testing.T) {
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			db := OpenDB(Config{Host: "127.0.0.1", Port: 1, Auth: "KERBEROS", TransportMode: transport})
			defer db.Close()
			if err := db.Ping(); err == nil || !strings.Contains(err.Error(), "connection refused") {
				t.Errorf("the error should say that the server can't be reached: %v", err)
			}
		})
	}
}

func TestKerberosWithoutTicket(t *testing.T) {
	t.Setenv("KRB5CCNAME", filepath.Join(t.TempDir(), "missing"))
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
			db := OpenDB(Config{Host: "127.0.0.1", Port: listener.port(), Auth: "KERBEROS", TransportMode: transport})
			defer db.Close()
			if db.Ping() == nil {
				t.Error("expected an error")
			}
			expectClosedSockets(t, listener)
		})
	}
}

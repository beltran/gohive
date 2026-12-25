//go:build kerberos

package gohive

import (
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

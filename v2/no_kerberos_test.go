//go:build !kerberos

package gohive

import (
	"strconv"
	"strings"
	"testing"
)

func TestKerberosIsNotBuilt(t *testing.T) {
	listener := (&fakeHive{}).serveBinary(t, "127.0.0.1:0")
	check := func(t *testing.T, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "-tags kerberos") {
			t.Errorf("the error should say how to build it: %v", err)
		}
	}
	for _, transport := range []string{"binary", "http"} {
		t.Run(transport, func(t *testing.T) {
			check(t, openDB(t, "hive://127.0.0.1:"+strconv.Itoa(listener.port())+"/default?auth=KERBEROS&transport="+transport).Ping())
		})
	}
	t.Run("metastore", func(t *testing.T) {
		_, err := ConnectToMetastore("127.0.0.1", listener.port(), "KERBEROS", nil)
		check(t, err)
	})
}

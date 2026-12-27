package gohive

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/beltran/gohive/v2/hiveserver"
)

// Without the reply its ID isn't known, so it has to be read to close the session.
func TestContextEndsWhileOpeningTheSession(t *testing.T) {
	hive := &fakeHive{}
	port := hive.serveHTTP(t, func(http.ResponseWriter, *http.Request) {
		hive.read(func() {
			if hive.openSessions == 0 {
				time.Sleep(500 * time.Millisecond)
			}
		})
	}).port()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	within(t, 400*time.Millisecond, func() {
		_, err := NewConnector(Config{Host: "127.0.0.1", Port: port, TransportMode: "http"}).Connect(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
	})
	eventually(t, "the session to be closed", func() (closed bool) {
		hive.read(func() { closed = hive.openSessions == 1 && hive.closedSessions == 1 })
		return
	})
}

// Closing the USE doesn't have more time than the context.
func TestContextEndsWhileClosingTheUse(t *testing.T) {
	hive := &fakeHive{}
	hive.onClose = func() *hiveserver.TStatus { time.Sleep(time.Second); return okStatus() }
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	within(t, 800*time.Millisecond, func() {
		_, err := NewConnector(Config{Host: "127.0.0.1", Port: hive.serveHTTP(t, nil).port(), TransportMode: "http", Database: "db"}).Connect(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want %v", err, context.DeadlineExceeded)
		}
	})
}

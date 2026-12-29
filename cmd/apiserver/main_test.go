package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

// SIGTERM must let a request that is already running finish.
func TestServeDrainsInFlightRequests(t *testing.T) {
	started := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, "done")
	})}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	handled := make(chan string, 1)
	go func() {
		res, err := http.Get("http://" + lis.Addr().String())
		if err != nil {
			handled <- err.Error()
			return
		}
		b, _ := io.ReadAll(res.Body)
		handled <- string(b)
	}()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-started; cancel() }()
	start := time.Now()
	if err := serve(ctx, srv, lis); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-handled:
		if got != "done" {
			t.Fatalf("request got %q", got)
		}
	case <-time.After(50 * time.Millisecond):
		t.Fatalf("serve returned after %v with a request still running", time.Since(start))
	}
}

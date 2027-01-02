package postgrestest

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

func TestGateHoldReleaseAndDrop(t *testing.T) {
	upstream, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upstream.Close() })

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, acceptErr := upstream.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = io.Copy(conn, conn)
	}()

	gate := NewGate(t, postgres.Config{Address: upstream.Addr().String()})
	client, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", gate.Config.Address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	gate.Hold()
	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	gate.Wait(t)

	if err := client.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if n, readErr := client.Read(buf); n != 0 || !errors.Is(readErr, os.ErrDeadlineExceeded) {
		t.Fatalf("read while held = (%d, %v), want (0, ErrDeadlineExceeded)", n, readErr)
	}
	if err := client.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	gate.Release()
	if _, err := io.ReadFull(client, buf); err != nil || !bytes.Equal(buf, []byte("ping")) {
		t.Fatalf("released reply = (%q, %v), want (ping, nil)", buf, err)
	}

	gate.Hold()
	if _, err := client.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	waitDeadline := time.Now().Add(2 * time.Second)
	for len(gate.waiting) == 0 {
		if time.Now().After(waitDeadline) {
			t.Fatal("timed out waiting for held reply signal")
		}
		time.Sleep(time.Millisecond)
	}
	gate.Release()
	if _, err := io.ReadFull(client, buf); err != nil || !bytes.Equal(buf, []byte("pong")) {
		t.Fatalf("second released reply = (%q, %v), want (pong, nil)", buf, err)
	}
	if got := len(gate.waiting); got != 1 {
		t.Fatalf("stale waiting signals before Hold = %d, want 1", got)
	}
	gate.Hold()
	if got := len(gate.waiting); got != 0 {
		t.Fatalf("Hold left %d stale waiting signals", got)
	}
	gate.Release()

	gate.Drop()
	gate.waiting <- struct{}{}
	for range 64 {
		gate.Hold()
		gate.mu.Lock()
		heldAfterDrop := gate.release != nil
		gate.mu.Unlock()
		if heldAfterDrop {
			t.Fatal("Hold allocated a release channel after Drop")
		}
	}
	<-serverDone
}

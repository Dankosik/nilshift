package postgrestest_test

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func TestGateHoldReleaseRepeatAndDrop(t *testing.T) {
	t.Parallel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	check(err)
	defer db.Close()
	deadline := time.Now().Add(5 * time.Second)
	check(db.SetDeadline(deadline))
	cfg := postgres.Config{Address: db.Addr().String(), MaxConns: 1}
	gate := postgrestest.NewGate(t, cfg)
	app, err := (&net.Dialer{Deadline: deadline}).DialContext(t.Context(), "tcp4", gate.Config.Address)
	check(err)
	defer app.Close()
	check(app.SetDeadline(deadline))
	server, err := db.Accept()
	check(err)
	defer server.Close()
	check(server.SetDeadline(deadline))

	send := func(conn net.Conn, msg string) {
		t.Helper()
		_, err := io.WriteString(conn, msg)
		check(err)
	}
	receive := func(conn net.Conn, want string) {
		t.Helper()
		buf := make([]byte, len(want))
		_, err := io.ReadFull(conn, buf)
		check(err)
		if string(buf) != want {
			t.Fatalf("got %q, want %q", buf, want)
		}
	}
	for _, msg := range []string{"first", "second"} {
		send(server, "pass")
		receive(app, "pass")
		gate.Hold()
		send(app, "request")
		receive(server, "request")
		send(server, msg)
		gate.Wait(t)
		check(app.SetReadDeadline(time.Now().Add(25 * time.Millisecond)))
		if n, err := app.Read(make([]byte, 1)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read while held = %d, %v", n, err)
		}
		check(app.SetReadDeadline(deadline))
		gate.Release()
		receive(app, msg)
	}
	gate.Hold()
	send(server, "drop")
	gate.Wait(t)
	gate.Drop()
	for _, conn := range []net.Conn{app, server} {
		if n, err := conn.Read(make([]byte, 1)); n != 0 || err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("read after drop = %d, %v", n, err)
		}
	}
	rebound, err := net.Listen("tcp4", gate.Config.Address)
	check(err)
	check(rebound.Close())
}

package inbox_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service/configerr"
)

type pgStub struct {
	addr    string
	mu      sync.Mutex
	queries []string
	dropOn  string
}

func startPGStub(t *testing.T, dropOn string) *pgStub {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stub := &pgStub{addr: ln.Addr().String(), dropOn: dropOn}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() { stub.serve(conn) })
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return stub
}

func (s *pgStub) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.queries)
}

func (s *pgStub) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:]))
	if n < 4 || n > 1<<16 {
		return
	}
	if _, err := io.CopyN(io.Discard, conn, int64(n-4)); err != nil {
		return
	}
	paramMsg := func(k, v string) []byte {
		body := k + "\x00" + v + "\x00"
		msg := append([]byte{'S'}, binary.BigEndian.AppendUint32(nil, uint32(4+len(body)))...)
		return append(msg, body...)
	}
	authOK := []byte{'R', 0, 0, 0, 8, 0, 0, 0, 0}
	readyIdle := []byte{'Z', 0, 0, 0, 5, 'I'}
	var startup []byte
	startup = append(startup, authOK...)
	startup = append(startup, paramMsg("standard_conforming_strings", "on")...)
	startup = append(startup, paramMsg("client_encoding", "UTF8")...)
	startup = append(startup, readyIdle...)
	if _, err := conn.Write(startup); err != nil {
		return
	}
	inTx := false
	for {
		var hdr [5]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		msgLen := int(binary.BigEndian.Uint32(hdr[1:])) - 4
		if msgLen < 0 || msgLen > 1<<16 {
			return
		}
		body := make([]byte, msgLen)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		if hdr[0] == 'X' {
			return
		}
		if hdr[0] != 'Q' {
			return
		}
		sql := strings.TrimRight(string(body), "\x00")
		s.mu.Lock()
		s.queries = append(s.queries, sql)
		s.mu.Unlock()
		lower := strings.ToLower(strings.TrimSpace(sql))
		if s.dropOn != "" && strings.HasPrefix(lower, s.dropOn) {
			return
		}
		tag := "SELECT 1"
		switch {
		case strings.HasPrefix(lower, "begin"):
			tag = "BEGIN"
			inTx = true
		case strings.HasPrefix(lower, "commit"):
			tag = "COMMIT"
			inTx = false
		case strings.HasPrefix(lower, "rollback"):
			tag = "ROLLBACK"
			inTx = false
		}
		var out []byte
		out = append(out, 'C')
		out = binary.BigEndian.AppendUint32(out, uint32(4+len(tag)+1))
		out = append(out, tag...)
		out = append(out, 0)
		status := byte('I')
		if inTx {
			status = 'T'
		}
		out = append(out, 'Z', 0, 0, 0, 5, status)
		if _, err := conn.Write(out); err != nil {
			return
		}
	}
}

type transactTracer struct {
	onAcquire  func()
	onBeginEnd func()
}

type beginQueryKey struct{}

func (tr transactTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	if tr.onAcquire != nil {
		tr.onAcquire()
	}
	return ctx
}

func (transactTracer) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {}

func (transactTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(data.SQL)), "begin") {
		return context.WithValue(ctx, beginQueryKey{}, true)
	}
	return ctx
}

func (tr transactTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if tr.onBeginEnd != nil && data.Err == nil && ctx.Value(beginQueryKey{}) != nil {
		tr.onBeginEnd()
	}
}

func openStubPool(t *testing.T, addr string, tracer transactTracer) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://worker@" + addr + "/orders?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestTransactGuardsAndCommitContract(t *testing.T) {
	t.Run("rejects_nil_work_and_nil_pool", func(t *testing.T) {
		if err := inbox.Transact(t.Context(), nil, nil); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("nil work = %v, want ErrAssembly", err)
		}
		if err := inbox.Transact(t.Context(), nil, func(pgx.Tx) error { return nil }); !errors.Is(err, inbox.ErrAccess) {
			t.Fatalf("nil pool = %v, want ErrAccess", err)
		}
	})

	t.Run("pre_begin_canceled_context_fails_closed_without_acquiring", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		closed := postgrestest.ClosedPool(t)
		if err := inbox.Transact(canceled, closed, func(pgx.Tx) error {
			t.Fatal("work entered on canceled context")
			return nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled closed pool = %v, want context.Canceled", err)
		}

		stub := startPGStub(t, "")
		acquired := false
		pool := openStubPool(t, stub.addr, transactTracer{onAcquire: func() { acquired = true }})
		if err := inbox.Transact(canceled, pool, func(pgx.Tx) error {
			t.Fatal("work entered on canceled context")
			return nil
		}); !errors.Is(err, context.Canceled) || acquired || len(stub.recorded()) != 0 {
			t.Fatalf("canceled live pool = %v acquired=%t queries=%v", err, acquired, stub.recorded())
		}
	})

	t.Run("positive_read_committed_commit", func(t *testing.T) {
		stub := startPGStub(t, "")
		pool := openStubPool(t, stub.addr, transactTracer{})
		worked := false
		if err := inbox.Transact(t.Context(), pool, func(pgx.Tx) error {
			worked = true
			return nil
		}); err != nil || !worked {
			t.Fatalf("Transact = %v worked=%t", err, worked)
		}
		got := stub.recorded()
		if len(got) != 2 || strings.ToLower(got[0]) != "begin isolation level read committed" || strings.ToLower(got[1]) != "commit" {
			t.Fatalf("queries = %v, want ReadCommitted begin + commit", got)
		}
		if pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked acquired conns: %d", pool.Stat().AcquiredConns())
		}
	})

	t.Run("canceled_after_begin_skips_work_and_rolls_back", func(t *testing.T) {
		stub := startPGStub(t, "")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		pool := openStubPool(t, stub.addr, transactTracer{onBeginEnd: cancel})
		err := inbox.Transact(ctx, pool, func(pgx.Tx) error {
			t.Fatal("work entered after context canceled during BeginTx")
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Transact canceled after begin = %v, want context.Canceled", err)
		}
		got := stub.recorded()
		if len(got) != 2 || strings.ToLower(got[0]) != "begin isolation level read committed" || strings.ToLower(got[1]) != "rollback" {
			t.Fatalf("queries = %v, want ReadCommitted begin + rollback", got)
		}
		if pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked acquired conns after rollback: %d", pool.Stat().AcquiredConns())
		}
	})

	t.Run("lost_commit_reply_wraps_uncertain_and_commit_unknown", func(t *testing.T) {
		stub := startPGStub(t, "commit")
		pool := openStubPool(t, stub.addr, transactTracer{})
		err := inbox.Transact(t.Context(), pool, func(pgx.Tx) error { return nil })
		if !errors.Is(err, inbox.ErrUncertain) || !errors.Is(err, postgres.ErrCommitUnknown) {
			t.Fatalf("dropped commit = %v, want ErrUncertain + ErrCommitUnknown", err)
		}
	})
}

func TestApplyTxIsolatesEffectFromMutatingDecoder(t *testing.T) {
	stub := startPGStub(t, "")
	pool := openStubPool(t, stub.addr, transactTracer{})
	subject := event.Subject("orders.created.v1")
	msg, err := subject.Encode(uuid.NewV7().String(), event.Occurrence{Entity: "order-1", OccurredAt: time.Now().UTC()}, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Clone(msg.Data)
	d := inbox.Delivery{
		LogicalConsumer: "audit",
		Stream:          "ORDERS",
		Generation:      "g1",
		Sequence:        1,
		Message:         msg,
	}
	var seenInEffect []byte
	h := inbox.Handle("audit", func(m event.Message) (event.Identity, []byte, error) {
		defer clear(m.Data)
		return subject.Decode(m)
	}, func(_ context.Context, _ pgx.Tx, got inbox.Delivery, _ event.Identity, _ []byte) error {
		seenInEffect = bytes.Clone(got.Message.Data)
		clear(got.Message.Data)
		return nil
	})
	if err := inbox.Process(t.Context(), pool, d, h); err != nil {
		t.Fatalf("Process = %v", err)
	}
	if !bytes.Equal(seenInEffect, original) || !bytes.Equal(d.Message.Data, original) {
		t.Fatalf("mutating decoder or effect corrupted bytes: effect=%x caller=%x want=%x", seenInEffect, d.Message.Data, original)
	}

	transient := errors.New("temporary downstream failure")
	failing := inbox.Handle("audit", subject.Decode, func(context.Context, pgx.Tx, inbox.Delivery, event.Identity, []byte) error {
		return transient
	})
	if err := inbox.Process(t.Context(), pool, d, failing); !errors.Is(err, transient) {
		t.Fatalf("Process(retryable effect error) = %v, want %v", err, transient)
	}
}

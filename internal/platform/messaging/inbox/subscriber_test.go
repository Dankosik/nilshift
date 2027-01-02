package inbox

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/service/configerr"
)

func TestSubscriberFailClosedOnNilAndCanceledStartup(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()

	if err := CheckAccess(t.Context(), &pgxpool.Pool{}, ""); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("CheckAccess(empty query) = %v, want configerr.ErrAssembly", err)
	}
	if err := CheckAccess(t.Context(), &pgxpool.Pool{}, "   \t\n"); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("CheckAccess(blank query) = %v, want configerr.ErrAssembly", err)
	}
	if err := CheckAccess(t.Context(), nil, "SELECT true"); !errors.Is(err, ErrAccess) {
		t.Fatalf("CheckAccess(nil pool) = %v, want ErrAccess", err)
	}
	if err := CheckAccess(canceled, &pgxpool.Pool{}, "SELECT true"); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
	}
	if _, err := NewSubscriber(t.Context(), nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("NewSubscriber(nil) = %v, want ErrAccess", err)
	}
	if _, err := NewSubscriber(canceled, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewSubscriber(canceled) = %v, want context.Canceled", err)
	}
	if _, err := NewSubscriber(expired, &pgxpool.Pool{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewSubscriber(expired) = %v, want context.DeadlineExceeded", err)
	}
	if !ValidSubscriptionName("c") || ValidSubscriptionName("") || ValidSubscriptionName(" c ") {
		t.Fatal("ValidSubscriptionName failed boundary check")
	}
}

type cachedConsumer struct {
	js.Consumer
	info  *js.ConsumerInfo
	next  *js.ConsumerInfo
	reads int
}

func unexpectedDelivery(t *testing.T, consumer string) Handler {
	return Handle(consumer, func(event.Message) (event.Identity, struct{}, error) {
		t.Fatal("unexpected delivery reached decoder")
		return event.Identity{}, struct{}{}, nil
	}, func(context.Context, pgx.Tx, Delivery, event.Identity, struct{}) error {
		t.Fatal("unexpected delivery reached effect")
		return nil
	})
}

func (c *cachedConsumer) CachedInfo() *js.ConsumerInfo {
	c.reads++
	info := c.info
	c.info = c.next
	return info
}

func TestSubscriberUsesValidatedConsumerInfo(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	valid := &js.ConsumerInfo{Name: "ORDERS_CREATED", Config: js.ConsumerConfig{
		Durable:            "ORDERS_CREATED",
		FilterSubject:      "orders.created.v1",
		AckWait:            HandlerBudget,
		MaxDeliver:         3,
		MaxRequestMaxBytes: 1024,
		MaxRequestExpires:  time.Second,
	}}
	unlimited := &js.ConsumerInfo{Name: valid.Name, Config: valid.Config}
	unlimited.Config.MaxDeliver = -1
	apply := unexpectedDelivery(t, "orders.created")
	subscriber := &Subscriber{pool: &pgxpool.Pool{}}

	for _, tc := range []struct {
		sub   *Subscriber
		apply Handler
	}{
		{nil, apply},
		{&Subscriber{}, apply},
		{subscriber, Handler{}},
		{subscriber, unexpectedDelivery(t, "other")},
	} {
		consumer := &cachedConsumer{info: valid}
		err := tc.sub.Run(ctx, consumer, "orders.created", "g1", tc.apply)
		if !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) || consumer.reads != 0 {
			t.Fatalf("incomplete subscriber: got %v after %d reads, want assembly failure before consumer access", err, consumer.reads)
		}
	}

	var nilConsumer *cachedConsumer
	for _, c := range []js.Consumer{nil, nilConsumer} {
		if err := subscriber.Run(ctx, c, "orders.created", "g1", apply); !errors.Is(err, configerr.ErrAssembly) || errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("Run(nil consumer %T) = %v, want configerr.ErrAssembly", c, err)
		}
	}

	consumer := &cachedConsumer{info: valid, next: unlimited}
	if err := subscriber.Run(ctx, consumer, "orders.created", "g1", apply); err != nil {
		t.Fatalf("Run with a valid first snapshot = %v, want nil", err)
	}
	if consumer.reads != 1 {
		t.Fatalf("Run with a valid first snapshot read %d snapshots, want 1", consumer.reads)
	}
	consumer = &cachedConsumer{info: unlimited, next: valid}
	if err := subscriber.Run(ctx, consumer, "orders.created", "g1", apply); !errors.Is(err, ErrConfig) {
		t.Fatalf("Run with an invalid first snapshot = %v, want ErrConfig", err)
	}
	if consumer.reads != 1 {
		t.Fatalf("Run with an invalid first snapshot read %d snapshots, want 1", consumer.reads)
	}
	t.Run("short_ack", func(t *testing.T) {
		info := *valid
		info.Config.AckWait = time.Second
		if err := subscriber.Run(ctx, &cachedConsumer{info: &info}, "orders.created", "g1", apply); !errors.Is(err, ErrConfig) {
			t.Fatalf("unsafe consumer = %v, want ErrConfig", err)
		}
	})
}

type stagedConsumer struct {
	cachedConsumer
	iter js.MessagesContext
	err  error
}

func (c *stagedConsumer) Messages(...js.PullMessagesOpt) (js.MessagesContext, error) {
	return c.iter, c.err
}

type stagedIterator struct {
	js.MessagesContext
	msg     js.Msg
	err     error
	stopped bool
	onNext  func()
}

func (it *stagedIterator) Next(...js.NextOpt) (js.Msg, error) {
	if it.onNext != nil {
		it.onNext()
	}
	return it.msg, it.err
}

func (it *stagedIterator) Stop() { it.stopped = true }

type stubMetadataMessage struct {
	js.Msg
	md  *js.MsgMetadata
	err error
}

func (m stubMetadataMessage) Metadata() (*js.MsgMetadata, error) {
	return m.md, m.err
}

func TestSubscriberClassifiesPullFailures(t *testing.T) {
	brokerErr := errors.New("broker tls://user:canary@broker.test:4222")
	info := &js.ConsumerInfo{
		Stream: "ORDERS",
		Name:   "ORDERS_CREATED",
		Config: js.ConsumerConfig{
			Durable:            "ORDERS_CREATED",
			FilterSubject:      "orders.created.v1",
			AckWait:            HandlerBudget,
			MaxDeliver:         3,
			MaxRequestMaxBytes: 1024,
			MaxRequestExpires:  time.Second,
		},
	}

	validMD := &js.MsgMetadata{Stream: "ORDERS", Consumer: "ORDERS_CREATED", Sequence: js.SequencePair{Stream: 1}, NumDelivered: 1}
	for _, tc := range []struct {
		name string
		iter *stagedIterator
		err  error
		want error
	}{
		{"pull", nil, brokerErr, ErrPull},
		{"fetch", &stagedIterator{err: brokerErr}, nil, ErrFetch},
		{"deleted", &stagedIterator{err: js.ErrConsumerDeleted}, nil, jetstream.ErrConsumer},
		{"metadata_err", &stagedIterator{msg: stubMetadataMessage{md: validMD, err: brokerErr}}, nil, ErrMetadataMismatch},
		{"metadata_nil", &stagedIterator{msg: stubMetadataMessage{}}, nil, ErrMetadataMismatch},
		{"metadata_stream", &stagedIterator{msg: stubMetadataMessage{md: &js.MsgMetadata{Stream: "OTHER", Consumer: "ORDERS_CREATED", Sequence: js.SequencePair{Stream: 1}, NumDelivered: 1}}}, nil, ErrMetadataMismatch},
		{"metadata_consumer", &stagedIterator{msg: stubMetadataMessage{md: &js.MsgMetadata{Stream: "ORDERS", Consumer: "OTHER", Sequence: js.SequencePair{Stream: 1}, NumDelivered: 1}}}, nil, ErrMetadataMismatch},
		{"metadata_zero_seq", &stagedIterator{msg: stubMetadataMessage{md: &js.MsgMetadata{Stream: "ORDERS", Consumer: "ORDERS_CREATED", Sequence: js.SequencePair{Stream: 0}, NumDelivered: 1}}}, nil, ErrMetadataMismatch},
		{"metadata_zero_delivered", &stagedIterator{msg: stubMetadataMessage{md: &js.MsgMetadata{Stream: "ORDERS", Consumer: "ORDERS_CREATED", Sequence: js.SequencePair{Stream: 1}, NumDelivered: 0}}}, nil, ErrMetadataMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			subscriber := &Subscriber{pool: &pgxpool.Pool{}}
			consumer := &stagedConsumer{info: info, iter: tc.iter, err: tc.err}
			apply := unexpectedDelivery(t, "orders.created")
			started, stopped := false, false
			subscriber.OnIteratorOpen = func() (func(), error) {
				started = true
				return func() {
					if tc.iter.stopped {
						t.Error("stopped the iterator before withdrawing readiness")
					}
					stopped = true
				}, nil
			}
			if tc.iter != nil {
				tc.iter.onNext = func() {
					if !started || stopped {
						t.Error("read without an active signal")
					}
				}
			}
			err := subscriber.Run(t.Context(), consumer, "orders.created", "g1", apply)
			if started != (tc.iter != nil) || started != stopped {
				t.Fatalf("unexpected lifecycle: started=%v stopped=%v", started, stopped)
			}
			if !errors.Is(err, tc.want) || errors.Is(err, brokerErr) || err.Error() != tc.want.Error() {
				t.Fatalf("Run = %v, want only the safe failure %v", err, tc.want)
			}
			if tc.iter != nil && !tc.iter.stopped {
				t.Fatal("Run did not stop the iterator")
			}
		})
	}
}

func TestIncompleteHandlerCannotConsume(t *testing.T) {
	decode := func(event.Message) (event.Identity, int, error) {
		t.Fatal("incomplete handler reached decoder")
		return event.Identity{}, 0, nil
	}
	effect := func(context.Context, pgx.Tx, Delivery, event.Identity, int) error {
		t.Fatal("incomplete handler reached effect")
		return nil
	}
	for _, h := range []Handler{
		{},
		Handle("c", nil, effect), Handle("c", decode, nil),
		Handle(" ", decode, effect), Handle("c ", decode, effect),
		HandleVerified("c", decode, effect, nil),
	} {
		if err := RedriveTx(t.Context(), nil, uuid.NewV7(), h); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("incomplete handler reached redrive: %v", err)
		}
		if err := Process(t.Context(), &pgxpool.Pool{}, Delivery{LogicalConsumer: "c", Final: true}, h); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("incomplete handler = %v, want assembly failure before database access", err)
		}
		if err := h.ApplyTx(t.Context(), nil, Delivery{}); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("incomplete handler in transaction = %v", err)
		}
	}
	if err := Handle("c", decode, effect).ApplyTx(t.Context(), nil, Delivery{LogicalConsumer: "c"}); !errors.Is(err, ErrAccess) {
		t.Fatalf("missing transaction = %v, want ErrAccess", err)
	}
	for _, name := range []string{"c ", "other"} {
		h := Handle("c ", decode, effect)
		if name == "other" {
			h = Handle("c", decode, effect)
		}
		d := Delivery{LogicalConsumer: name, Final: true}
		if err := Process(t.Context(), nil, d, h); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("direct delivery to %q: %v", name, err)
		}
		if err := h.ApplyTx(t.Context(), nil, d); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("ApplyTx to %q: %v", name, err)
		}
		if _, err := h.CaptureMissing(t.Context(), nil, d); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("capture for %q: %v", name, err)
		}
	}

	subject := event.Subject("orders.created.v1")
	o := event.Occurrence{Entity: "order-1", Revision: 1, OccurredAt: time.Now().UTC()}
	validMsg, err := subject.Encode(uuid.NewV7().String(), o, []byte("ok"))
	if err != nil {
		t.Fatal(err)
	}
	otherMsg, err := event.Subject("orders.other.v1").Encode(uuid.NewV7().String(), o, []byte("ok"))
	if err != nil {
		t.Fatal(err)
	}
	strictHandler := Handle("c", func(m event.Message) (event.Identity, []byte, error) {
		return subject.Decode(m)
	}, func(context.Context, pgx.Tx, Delivery, event.Identity, []byte) error {
		t.Fatal("CaptureMissing reached effect")
		return nil
	})
	for _, tc := range []struct {
		name string
		h    Handler
		msg  event.Message
		want error
	}{
		{"invalid_envelope", strictHandler, event.Message{Subject: string(subject), Data: []byte("bad")}, ErrInvalid},
		{"unsupported_subject", strictHandler, otherMsg, ErrIncompatible},
		{"substituted_identity", Handle("c", func(m event.Message) (event.Identity, []byte, error) {
			id, payload, err := subject.Decode(m)
			id.Digest = [32]byte{}
			return id, payload, err
		}, func(context.Context, pgx.Tx, Delivery, event.Identity, []byte) error { return nil }), validMsg, ErrConflict},
		{"valid_reaches_db_check", strictHandler, validMsg, ErrAccess},
	} {
		t.Run("capture_missing/"+tc.name, func(t *testing.T) {
			d := Delivery{LogicalConsumer: "c", Stream: "ORDERS", Generation: "g1", Sequence: 1, Message: tc.msg}
			if id, err := tc.h.CaptureMissing(t.Context(), nil, d); id != uuid.Nil() || !errors.Is(err, tc.want) {
				t.Fatalf("CaptureMissing(%s) = (%v, %v), want (nil, %v)", tc.name, id, err, tc.want)
			}
		})
	}
}

func TestProcessAndTransactFailClosedOnNilDependencies(t *testing.T) {
	noopApply := unexpectedDelivery(t, "orders.created")
	noopWork := func(pgx.Tx) error { return nil }
	finalDelivery := Delivery{LogicalConsumer: "orders.created", Final: true}

	if err := Process(t.Context(), nil, finalDelivery, noopApply); !errors.Is(err, ErrAccess) {
		t.Fatalf("Process(nil pool) = %v, want ErrAccess", err)
	}
	if err := Transact(t.Context(), &pgxpool.Pool{}, nil); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("Transact(nil work) = %v, want configerr.ErrAssembly", err)
	}
	if err := Transact(t.Context(), nil, noopWork); !errors.Is(err, ErrAccess) {
		t.Fatalf("Transact(nil pool) = %v, want ErrAccess", err)
	}
	if err := RedriveTx(t.Context(), nil, uuid.Nil(), noopApply); !errors.Is(err, ErrInvalid) {
		t.Fatalf("RedriveTx(nil uuid) = %v, want ErrInvalid", err)
	}
	if err := RedriveTx(t.Context(), nil, uuid.NewV7(), noopApply); !errors.Is(err, ErrAccess) {
		t.Fatalf("RedriveTx(nil tx) = %v, want ErrAccess", err)
	}
}

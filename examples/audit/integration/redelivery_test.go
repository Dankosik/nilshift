//go:build integration

package integration_test

import (
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/audit"
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/rpc/peer/peertest"
)

const (
	rolePublisher   = "orders_pub"
	roleSubscriber  = "audit_sub"
	roleProvisioner = "js_provisioner"
)

const auditNATSConfTemplate = `host: "127.0.0.1"
port: -1
max_payload: 131072
jetstream {
  store_dir: %q
  max_file_store: 128MB
  max_memory_store: 16MB
  sync_interval: always
}
tls {
  cert_file: %q
  key_file: %q
  ca_file: %q
  verify_and_map: true
}
authorization {
  users: [
    {user: "CN=orders_pub", permissions: {
      publish: ["orders.drafted.v1"]
      subscribe: "_INBOX.orders_pub.>"
    }}
    {user: "CN=audit_sub", permissions: {
      publish: [
        "$JS.API.CONSUMER.INFO.ORDERS.AUDIT_ORDER_DRAFTED",
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.AUDIT_ORDER_DRAFTED",
        "$JS.ACK.ORDERS.AUDIT_ORDER_DRAFTED.>"
      ]
      subscribe: "_INBOX.audit_sub.>"
    }}
    {user: "CN=js_provisioner", permissions: {
      publish: [
        "$JS.API.INFO",
        "$JS.API.STREAM.INFO.*", "$JS.API.STREAM.CREATE.*",
        "$JS.API.CONSUMER.INFO.ORDERS.*", "$JS.API.CONSUMER.CREATE.ORDERS.>",
        "$JS.API.CONSUMER.DURABLE.CREATE.ORDERS.*"
      ]
      subscribe: "_INBOX.js_provisioner.>"
    }}
  ]
}
`

type localBroker struct {
	dir     string
	address string
}

func (b *localBroker) config(role string) jetstream.Config {
	return jetstream.Config{
		URL:         b.address,
		CAFile:      filepath.Join(b.dir, "ca.pem"),
		CertFile:    filepath.Join(b.dir, role+".pem"),
		KeyFile:     filepath.Join(b.dir, role+".key"),
		InboxPrefix: "_INBOX." + role,
	}
}

func startLocalBroker(t *testing.T) *localBroker {
	t.Helper()
	dir := t.TempDir()
	roles := []string{rolePublisher, roleSubscriber, roleProvisioner}
	specs := make([]peertest.CertSpec, 0, len(roles)+1)
	specs = append(specs, peertest.CertSpec{
		Name:       "server",
		CommonName: "server",
		SANs:       []string{"server.test"},
		IPs:        []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		EKU:        []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	for _, role := range roles {
		specs = append(specs, peertest.CertSpec{
			Name:       role,
			CommonName: role,
			EKU:        []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
	}
	if err := peertest.WritePKIToDir(dir, time.Now(), specs...); err != nil {
		t.Fatal(err)
	}
	confPath := filepath.Join(dir, "nats.conf")
	conf := fmt.Sprintf(auditNATSConfTemplate,
		filepath.Join(dir, "store"),
		filepath.Join(dir, "server.pem"),
		filepath.Join(dir, "server.key"),
		filepath.Join(dir, "ca.pem"),
	)
	if err := os.WriteFile(confPath, []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}

	stderrFile, err := os.CreateTemp(dir, "nats-stderr-*.log")
	if err != nil {
		t.Fatal(err)
	}
	stderrPath := stderrFile.Name()
	cmd := exec.Command("nats-server", "-c", confPath, "--ports_file_dir", dir)
	cmd.Stderr = stderrFile
	if err := cmd.Start(); err != nil {
		_ = stderrFile.Close()
		t.Fatalf("start nats-server (ensure nats-server is on PATH): %v", err)
	}
	_ = stderrFile.Close()

	var waitErr error
	done := make(chan struct{})
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Error(err)
		}
		select {
		case <-done:
			if waitErr != nil {
				t.Error(waitErr)
			}
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Errorf("nats-server failed to stop: %v", waitErr)
		}
	})

	portsPath := filepath.Join(dir, fmt.Sprintf("nats-server_%d.ports", cmd.Process.Pid))
	type natsPorts struct {
		Nats []string `json:"nats"`
	}
	waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("broker ports file not ready")
	var exited bool
	ports, err := backoff.Retry(waitCtx, func() (natsPorts, error) {
		var ports natsPorts
		if b, readErr := os.ReadFile(portsPath); readErr == nil && json.Unmarshal(b, &ports) == nil && len(ports.Nats) == 1 {
			return ports, nil
		}
		select {
		case <-done:
			exited = true
			return natsPorts{}, backoff.Permanent(errors.New("broker exited"))
		default:
			return natsPorts{}, pending
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if exited {
		stderrBytes, _ := os.ReadFile(stderrPath)
		t.Fatalf("nats-server startup: %v %s", waitErr, stderrBytes)
	}
	if err != nil {
		stderrBytes, _ := os.ReadFile(stderrPath)
		t.Fatalf("nats-server did not report a port: %v %s", err, stderrBytes)
	}

	b := &localBroker{dir: dir, address: ports.Nats[0]}
	prov, err := jetstream.Open(t.Context(), b.config(roleProvisioner))
	if err != nil {
		t.Fatal(err)
	}
	defer prov.Conn.Close()

	streamCfg := js.StreamConfig{
		Name:        "ORDERS",
		Subjects:    []string{drafted.Subject},
		Retention:   js.LimitsPolicy,
		Storage:     js.FileStorage,
		Replicas:    1,
		Discard:     js.DiscardNew,
		MaxAge:      time.Hour,
		MaxBytes:    16 << 20,
		MaxMsgs:     256,
		MaxMsgSize:  65536,
		Duplicates:  2 * time.Second,
		AllowDirect: false,
	}
	stream, err := prov.JS.CreateStream(t.Context(), streamCfg)
	if err != nil {
		t.Fatalf("create ORDERS stream: %v", err)
	}
	consumerCfg := js.ConsumerConfig{
		Durable:            "AUDIT_ORDER_DRAFTED",
		FilterSubject:      drafted.Subject,
		DeliverPolicy:      js.DeliverAllPolicy,
		ReplayPolicy:       js.ReplayInstantPolicy,
		AckPolicy:          js.AckExplicitPolicy,
		AckWait:            3 * time.Second,
		BackOff:            []time.Duration{3 * time.Second, 3 * time.Second},
		MaxDeliver:         3,
		MaxAckPending:      2,
		MaxWaiting:         4,
		MaxRequestBatch:    1,
		MaxRequestMaxBytes: 131072,
		MaxRequestExpires:  5 * time.Second,
	}
	consumer, err := prov.JS.CreateConsumer(t.Context(), "ORDERS", consumerCfg)
	if err != nil {
		t.Fatalf("create AUDIT_ORDER_DRAFTED consumer: %v", err)
	}
	spec := jetstream.ConsumerSpec{
		Stream:        "ORDERS",
		Durable:       consumerCfg.Durable,
		Subject:       consumerCfg.FilterSubject,
		HandlerBudget: inbox.HandlerBudget,
	}
	if err := spec.CheckDelivery(stream.CachedInfo().Config, consumer.CachedInfo()); err != nil {
		t.Fatalf("incompatible delivery config: %v", err)
	}
	return b
}

func publishEvent(ctx context.Context, c *jetstream.Client, stream string, m event.Message) (*js.PubAck, error) {
	id, err := event.Parse(m)
	if err != nil {
		return nil, err
	}
	msg := nats.NewMsg(m.Subject)
	msg.Data = m.Data
	msg.Header.Set(js.MsgIDHeader, id.ID)
	return c.Publish(ctx, stream, msg)
}

func TestRedelivery(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db := postgrestest.Start(t, "../cmd/migrate")
	b := startLocalBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := runner.Config{Postgres: db.Worker, JetStream: b.config(roleSubscriber), Generation: "g1", LogicalConsumer: "audit.order_drafted", Durable: "AUDIT_ORDER_DRAFTED"}
	pool, err := postgres.NewWorkerPool(ctx, "audit", cfg.Postgres)
	check(err)
	defer pool.Close()
	open := func(role string) *jetstream.Client {
		c, err := jetstream.Open(ctx, b.config(role))
		check(err)
		t.Cleanup(c.Conn.Close)
		return c
	}
	observer, err := open(roleProvisioner).JS.Consumer(ctx, "ORDERS", cfg.Durable)
	check(err)
	id := uuid.NewV7().String()
	draft := uuid.New().String()
	product := uuid.New().String()
	msg, err := drafted.Encode(id, time.Now(), &v1.OrderDrafted{DraftId: draft, ProductId: product, Quantity: new(int32(3)), AmountMinor: new(int64(500)), Currency: "USD", OfferRevision: new(int64(7))})
	check(err)
	ack, err := publishEvent(ctx, open(rolePublisher), "ORDERS", msg)
	check(err)
	consumer, err := open(roleSubscriber).JS.Consumer(ctx, "ORDERS", cfg.Durable)
	check(err)
	it, err := consumer.Messages(js.PullMaxMessagesWithBytesLimit(1, jetstream.PullBytes(consumer.CachedInfo().Config)), js.PullExpiry(jetstream.PullExpiry))
	check(err)
	defer it.Stop()
	first, err := it.Next(js.NextContext(ctx))
	check(err)
	md, err := first.Metadata()
	check(err)
	if md.NumDelivered != 1 || md.Sequence.Stream != ack.Sequence {
		t.Fatal("unexpected first delivery")
	}
	d := inbox.Delivery{Message: event.Message{Subject: first.Subject(), Data: first.Data()}, Stream: md.Stream, Sequence: md.Sequence.Stream, Generation: cfg.Generation, LogicalConsumer: cfg.LogicalConsumer}
	handler, err := audit.Subscriber().Apply(ctx, pool, cfg, nil)
	check(err)
	check(inbox.Process(ctx, pool, d, handler))
	it.Stop()
	state := func() {
		t.Helper()
		var ok bool
		check(pool.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(logical_consumer=$1 AND event_id=$2 AND draft_id=$3
 AND product_id=$4 AND quantity=3 AND amount_minor=500 AND currency='USD' AND offer_revision=7)
 AND (SELECT count(*)=1 FROM app.inbox) AND NOT EXISTS(TABLE app.inbox_quarantine) FROM app.audit_entry`,
			cfg.LogicalConsumer, id, draft, product).Scan(&ok))
		if !ok {
			t.Fatal("expected one matching audit entry, one receipt and no quarantine")
		}
	}
	state()
	info, err := observer.Info(ctx)
	check(err)
	if info.NumAckPending != 1 || info.AckFloor.Stream >= ack.Sequence {
		t.Fatal("missing unacknowledged delivery")
	}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- audit.Subscriber().Run(run, cfg) }()
	var runErr error
	exited := false
	defer func() {
		stop()
		if !exited {
			runErr = <-done
		}
		check(runErr)
	}()
	wait, finish := context.WithTimeout(ctx, 10*time.Second)
	defer finish()
	_, err = backoff.Retry(wait, func() (bool, error) {
		select {
		case runErr = <-done:
			exited = true
			return false, backoff.Permanent(errors.Join(errors.New("subscriber exited before redelivery"), runErr))
		default:
		}
		info, err := observer.Info(wait)
		if err != nil {
			return false, backoff.Permanent(err)
		}
		if info.Delivered.Consumer != 2 || info.AckFloor.Stream != ack.Sequence || info.NumAckPending != 0 {
			return false, errors.New("waiting for second delivery and ACK")
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	check(err)
	state()
	t.Logf("Event %s acknowledged on delivery 2 with one audit entry", id)
}

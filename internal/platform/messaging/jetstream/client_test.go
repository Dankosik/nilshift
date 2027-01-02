package jetstream

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/tlsroots"
)

func TestConfigRequiresOneTLSAuthorityAndRoleInbox(t *testing.T) {
	good := Config{URL: "tls://localhost:4222", CAFile: "ca.pem", CertFile: "cert.pem", KeyFile: "key.pem", InboxPrefix: "_INBOX.example"}
	for _, validURL := range []string{
		"tls://localhost:4222",
		"tls://broker.test:4222",
		"tls://127.0.0.1:4222",
		"tls://[2001:db8::1]:4222",
	} {
		cfg := good
		cfg.URL = validURL
		if !cfg.validEndpoint() {
			t.Fatalf("valid URL %q rejected", validURL)
		}
	}
	for _, bad := range []string{
		"", "nats://localhost:4222", "TLS://localhost:4222",
		"tls://localhost:4222/path", "tls://localhost:4222,tls://other:4222", "tls://0.0.0.0:4222",
	} {
		cfg := good
		cfg.URL = bad
		err := failedOpen(t, t.Context(), cfg)
		d, ok := configerr.Details(err)
		if !errors.Is(err, ErrConfig) || !ok || d.Component != "jetstream" || d.Field != "URL" || d.Reason != "invalid" {
			t.Fatalf("invalid address %q = (%v, %+v), want jetstream/URL/invalid", bad, err, d)
		}
	}
	for _, prefix := range []string{
		"", "_INBOX", "_INBOX.", "OTHER.example",
		"_INBOX.*", "_INBOX.other.>", "_INBOX.example\r\n", "_INBOX.\xff",
		"_INBOX./", "_INBOX.:", "_INBOX.@", "_INBOX.[", "_INBOX.`", "_INBOX.{",
	} {
		cfg := good
		cfg.InboxPrefix = prefix
		err := failedOpen(t, t.Context(), cfg)
		d, ok := configerr.Details(err)
		if !errors.Is(err, ErrConfig) || !ok || d.Component != "jetstream" || d.Field != "InboxPrefix" || d.Reason != "invalid" {
			t.Fatalf("invalid reply prefix %q = (%v, %+v), want jetstream/InboxPrefix/invalid", prefix, err, d)
		}
	}
	for _, prefix := range []string{"_INBOX.a", "_INBOX.z", "_INBOX.A", "_INBOX.Z", "_INBOX.0", "_INBOX.9", "_INBOX._", "_INBOX.-", "_INBOX.azAZ09_-"} {
		cfg := good
		cfg.InboxPrefix = prefix
		err := failedOpen(t, t.Context(), cfg)
		d, ok := configerr.Details(err)
		if !errors.Is(err, ErrConfig) || !ok || d.Field == "InboxPrefix" || d.Field == "URL" {
			t.Fatalf("valid reply prefix %q failed prefix/URL check: (%v, %+v)", prefix, err, d)
		}
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := failedOpen(t, cancelled, good); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := failedOpen(t, cancelled, Config{}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrConfig) {
		t.Fatal("pre-canceled context with invalid config must return context.Canceled")
	}
}

func TestOpenRejectsInvalidLocalTrustBeforeDial(t *testing.T) {
	ca, cert, key := writeTestCertFiles(t)
	_, server, serverKey := writeClientFiles(t, time.Now().Add(time.Hour), x509.ExtKeyUsageServerAuth)
	oversizedCA := filepath.Join(t.TempDir(), "oversized.pem")
	if err := os.WriteFile(oversizedCA, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(oversizedCA, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(t.TempDir(), "private-marker.pem")
	if err := os.WriteFile(bad, []byte("synthetic-secret-marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, ca, cert, key, field, reason string
	}{
		{"missing_roots", bad + ".missing", cert, key, "CAFile", "unreadable"},
		{"system_roots", tlsroots.System, cert, key, "CAFile", "unsupported"},
		{"malformed_roots", bad, cert, key, "CAFile", "invalid"},
		{"malformed_certificate", ca, bad, key, "CertFile/KeyFile", "invalid"},
		{"server_only", ca, server, serverKey, "CertFile", "invalid"},
		{"oversized_roots", oversizedCA, cert, key, "CAFile", "too_large"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{URL: "tls://localhost:4222", CAFile: tc.ca, CertFile: tc.cert, KeyFile: tc.key, InboxPrefix: "_INBOX.example"}
			tcp := &net.Dialer{ControlContext: func(context.Context, string, string, syscall.RawConn) error {
				t.Error("attempted dial with invalid local credentials")
				return syscall.ECONNREFUSED
			}}
			c, err := openWithDialer(t.Context(), cfg, tcp, openTimeout)
			requireNoClient(t, c)
			if tc.reason == "too_large" && !errors.Is(err, regfile.ErrTooLarge) {
				t.Errorf("lost size cause: %v", err)
			}
			d, ok := configerr.Details(err)
			if !errors.Is(err, ErrConfig) || !ok || d.Component != "jetstream" || d.Field != tc.field || d.Reason != tc.reason {
				t.Fatalf("local TLS error = (%v, %+v), want jetstream/%s/%s", err, d, tc.field, tc.reason)
			}
		})
	}
}

func TestOpenRejectsSystemTrustEvenWithLiteralSystemFile(t *testing.T) {
	ca, cert, key := writeTestCertFiles(t)
	pemBytes, err := os.ReadFile(ca)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, tlsroots.System), pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	explicit := Config{URL: "tls://localhost:4222", CAFile: ca, CertFile: cert, KeyFile: key, InboxPrefix: "_INBOX.example"}
	if roots, err := explicit.rootCAs(); err != nil || roots == nil {
		t.Fatalf("explicit CAFile rootCAs = (%v, %v), want non-nil pool", roots, err)
	}

	systemCfg := explicit
	systemCfg.CAFile = tlsroots.System
	tcp := &net.Dialer{ControlContext: func(context.Context, string, string, syscall.RawConn) error {
		t.Error("attempted dial with tlsroots.System")
		return syscall.ECONNREFUSED
	}}
	c, err := openWithDialer(t.Context(), systemCfg, tcp, openTimeout)
	requireNoClient(t, c)
	d, ok := configerr.Details(err)
	if !errors.Is(err, ErrConfig) || !ok || d.Component != "jetstream" || d.Field != "CAFile" || d.Reason != "unsupported" {
		t.Fatalf("system CAFile error = (%v, %+v), want jetstream/CAFile/unsupported", err, d)
	}
}

func TestReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		want   string
		wantOK bool
	}{
		{"consumer", ErrConsumer, "jetstream_consumer", true},
		{"permission", ErrPermission, "jetstream_access_denied", true},
		{"unavailable", ErrUnavailable, "jetstream_unavailable", true},
		{"drain", ErrDrain, "jetstream_drain", true},
		{"consumer_precedes_all", errors.Join(ErrDrain, ErrUnavailable, ErrPermission, ErrConsumer), "jetstream_consumer", true},
		{"permission_precedes_unavailable", errors.Join(ErrDrain, ErrUnavailable, ErrPermission), "jetstream_access_denied", true},
		{"unavailable_precedes_drain", errors.Join(ErrDrain, ErrUnavailable), "jetstream_unavailable", true},
		{"config_not_matched", ErrConfig, "", false},
		{"stream_not_matched", ErrStream, "", false},
		{"unknown", errors.New("private-canary"), "", false},
		{"nil", nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := Reason(tc.err)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("Reason(%v) = (%q, %t), want (%q, %t)", tc.err, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestMissingClient(t *testing.T) {
	var zero Client
	spec := ConsumerSpec{Stream: "SAMPLE", Durable: "DURABLE", Subject: "sample.created.v1", HandlerBudget: time.Second}
	runErr := errors.New("run failed")
	for _, c := range []*Client{&zero, nil, {Conn: &nats.Conn{}}, {closed: make(chan struct{})}} {
		if c.Ready() {
			t.Fatal("missing client reported ready")
		}
		if _, err := c.Bind(t.Context(), spec); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Bind = %v, want ErrUnavailable", err)
		}
		if _, err := c.Publish(t.Context(), spec.Stream, nats.NewMsg(spec.Subject)); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Publish = %v, want ErrUnavailable", err)
		}
		if err := c.Drain(t.Context()); !errors.Is(err, ErrDrain) {
			t.Fatalf("Drain = %v, want ErrDrain", err)
		}
		if err := c.DrainBounded(t.Context()); !errors.Is(err, ErrDrain) {
			t.Fatalf("DrainBounded = %v, want ErrDrain", err)
		}
		if err := c.DrainAfterRun(t.Context(), runErr); !errors.Is(err, runErr) || !errors.Is(err, ErrDrain) {
			t.Fatalf("DrainAfterRun = %v, want joined runErr and ErrDrain", err)
		}
	}
}

type stubJS struct {
	js.JetStream
	consumer   js.Consumer
	err        error
	publishMsg func(context.Context, *nats.Msg, ...js.PublishOpt) (*js.PubAck, error)
}

func (s *stubJS) Consumer(context.Context, string, string) (js.Consumer, error) {
	return s.consumer, s.err
}

func (s *stubJS) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...js.PublishOpt) (*js.PubAck, error) {
	if s.publishMsg != nil {
		return s.publishMsg(ctx, msg, opts...)
	}
	return nil, s.err
}

func TestPublishGuardsAndHeaderIsolation(t *testing.T) {
	called := 0
	var gotSubject, gotMsgID, gotBody string
	c := &Client{JS: &stubJS{publishMsg: func(_ context.Context, msg *nats.Msg, _ ...js.PublishOpt) (*js.PubAck, error) {
		called++
		gotSubject = msg.Subject
		gotMsgID = msg.Header.Get(js.MsgIDHeader)
		gotBody = string(msg.Data)
		if msg.Header == nil {
			msg.Header = nats.Header{}
		}
		msg.Header.Set(js.ExpectedStreamHeader, "ORDERS")
		return &js.PubAck{Stream: "ORDERS", Sequence: 1}, nil
	}}}

	if _, err := c.Publish(t.Context(), "", nats.NewMsg("orders.drafted.v1")); !errors.Is(err, ErrStream) || called != 0 {
		t.Fatalf("empty stream Publish = %v (called=%d), want ErrStream", err, called)
	}
	if _, err := c.Publish(t.Context(), "ORDERS", nil); !errors.Is(err, nats.ErrInvalidMsg) || called != 0 {
		t.Fatalf("nil msg Publish = %v (called=%d), want ErrInvalidMsg", err, called)
	}

	withHeaders := nats.NewMsg("orders.drafted.v1")
	withHeaders.Header.Set(js.MsgIDHeader, "id-1")
	withHeaders.Data = []byte("payload-1")
	ack, err := c.Publish(t.Context(), "ORDERS", withHeaders)
	if err != nil || ack == nil || ack.Sequence != 1 || called != 1 {
		t.Fatalf("Publish = (%v, %v) called=%d", ack, err, called)
	}
	if gotSubject != "orders.drafted.v1" || gotMsgID != "id-1" || gotBody != "payload-1" {
		t.Fatalf("forwarded message = (%q, %q, %q), want (orders.drafted.v1, id-1, payload-1)", gotSubject, gotMsgID, gotBody)
	}
	if got := withHeaders.Header.Get(js.ExpectedStreamHeader); got != "" {
		t.Fatalf("Publish mutated caller header: %q", got)
	}
	if got := withHeaders.Header.Get(js.MsgIDHeader); got != "id-1" {
		t.Fatalf("Publish altered caller MsgIDHeader: %q", got)
	}

	withoutHeaders := &nats.Msg{Subject: "orders.drafted.v1", Data: []byte("body")}
	if _, err := c.Publish(t.Context(), "ORDERS", withoutHeaders); err != nil {
		t.Fatalf("Publish(nil header) = %v", err)
	}
	if gotSubject != "orders.drafted.v1" || gotMsgID != "" || gotBody != "body" {
		t.Fatalf("forwarded nil-header message = (%q, %q, %q)", gotSubject, gotMsgID, gotBody)
	}
	if withoutHeaders.Header != nil {
		t.Fatalf("Publish allocated caller nil Header: %v", withoutHeaders.Header)
	}
}

func TestCheckedPullInfo(t *testing.T) {
	if info, maxDeliver := CheckedPullInfo(nil, time.Second); info != nil || maxDeliver != 0 {
		t.Fatalf("CheckedPullInfo(nil) = (%v, %d), want (nil, 0)", info, maxDeliver)
	}
	if info, maxDeliver := CheckedPullInfo(&stubConsumer{}, time.Second); info != nil || maxDeliver != 0 {
		t.Fatalf("CheckedPullInfo(nil info) = (%v, %d), want (nil, 0)", info, maxDeliver)
	}
	bad := &stubConsumer{info: &js.ConsumerInfo{Stream: "ORDERS", Config: js.ConsumerConfig{Durable: "D"}}}
	if info, maxDeliver := CheckedPullInfo(bad, time.Second); info != nil || maxDeliver != 0 {
		t.Fatalf("CheckedPullInfo(invalid) = (%v, %d), want (nil, 0)", info, maxDeliver)
	}
	wantInfo := &js.ConsumerInfo{
		Stream: "ORDERS",
		Config: js.ConsumerConfig{
			Durable:           "AUDIT",
			FilterSubject:     "orders.drafted.v1",
			AckPolicy:         js.AckExplicitPolicy,
			DeliverPolicy:     js.DeliverAllPolicy,
			AckWait:           time.Second,
			MaxDeliver:        4,
			MaxRequestExpires: PullExpiry,
		},
	}
	gotInfo, maxDeliver := CheckedPullInfo(&stubConsumer{info: wantInfo}, time.Second)
	if gotInfo != wantInfo || maxDeliver != 4 {
		t.Fatalf("CheckedPullInfo(valid) = (%v, %d), want (%v, 4)", gotInfo, maxDeliver, wantInfo)
	}
}

func TestOpenErrorWithoutStartupDeadline(t *testing.T) {
	if err := openError(t.Context(), t.Context(), nil); err != nil {
		t.Fatalf("openError(no deadline, nil cause) = %v, want nil", err)
	}
}

type stubConsumer struct {
	js.Consumer
	info *js.ConsumerInfo
}

func (s *stubConsumer) CachedInfo() *js.ConsumerInfo {
	return s.info
}

func TestBindValidation(t *testing.T) {
	baseSpec := func() ConsumerSpec {
		return ConsumerSpec{
			Stream:        "ORDERS",
			Durable:       "AUDIT_ORDER_DRAFTED",
			Subject:       "orders.drafted.v1",
			HandlerBudget: time.Second,
		}
	}
	baseCfg := func() js.ConsumerConfig {
		return js.ConsumerConfig{
			Durable:            "AUDIT_ORDER_DRAFTED",
			FilterSubject:      "orders.drafted.v1",
			AckPolicy:          js.AckExplicitPolicy,
			DeliverPolicy:      js.DeliverAllPolicy,
			AckWait:            time.Second,
			BackOff:            []time.Duration{time.Second, 2 * time.Second},
			MaxDeliver:         3,
			MaxRequestBatch:    1,
			MaxRequestMaxBytes: 128 << 10,
			MaxRequestExpires:  5 * time.Second,
			MaxAckPending:      2,
		}
	}

	for _, tc := range []struct {
		name        string
		cause, want error
		denied      bool
	}{
		{name: "missing_consumer", cause: js.ErrConsumerNotFound, want: ErrConsumer},
		{name: "missing_stream", cause: js.ErrStreamNotFound, want: ErrConsumer},
		{name: "push", cause: js.ErrNotPullConsumer, want: ErrConsumer},
		{name: "invalid_consumer", cause: js.ErrInvalidConsumerName, want: ErrConfig},
		{name: "invalid_stream", cause: js.ErrInvalidStreamName, want: ErrConfig},
		{name: "required_stream", cause: js.ErrStreamNameRequired, want: ErrConfig},
		{name: "permission_denied", cause: context.DeadlineExceeded, want: ErrPermission, denied: true},
		{name: "timeout", cause: context.DeadlineExceeded, want: context.DeadlineExceeded},
		{name: "canceled", cause: context.Canceled, want: context.Canceled},
		{name: "unavailable", cause: io.ErrUnexpectedEOF, want: ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Client{JS: &stubJS{err: tc.cause}}
			if tc.denied {
				c.denied.Store(true)
			}
			if _, err := c.Bind(t.Context(), baseSpec()); !errors.Is(err, tc.want) {
				t.Fatalf("Bind lookup error = %v, want %v", err, tc.want)
			}
		})
	}

	t.Run("nil_cached_info", func(t *testing.T) {
		c := &Client{JS: &stubJS{consumer: &stubConsumer{}}}
		if _, err := c.Bind(t.Context(), baseSpec()); !errors.Is(err, ErrConsumer) {
			t.Fatalf("Bind nil cached info = %v, want ErrConsumer", err)
		}
	})

	for _, tc := range []struct {
		name   string
		modify func(*ConsumerSpec, *js.ConsumerConfig)
	}{
		{"valid_with_backoff", func(*ConsumerSpec, *js.ConsumerConfig) {}},
		{"valid_without_backoff", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.BackOff = nil }},
		{"valid_backoff_len_equals_max_deliver", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 2 }},
		{"valid_smaller_max_request_bytes", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = 64 << 10 }},
		{"valid_custom_limits", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.MaxRequestBatch = 0
			cfg.MaxAckPending = 16
			cfg.MaxRequestMaxBytes = 1 << 20
		}},
		{"valid_boundary_limits", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.MaxDeliver = 1
			cfg.BackOff = nil
			cfg.MaxRequestMaxBytes = 0
			cfg.MaxRequestExpires = PullExpiry
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec()
			cfg := baseCfg()
			tc.modify(&spec, &cfg)
			want := &stubConsumer{info: &js.ConsumerInfo{Stream: spec.Stream, Config: cfg}}
			c := &Client{JS: &stubJS{consumer: want}}
			got, err := c.Bind(t.Context(), spec)
			if err != nil || got != want {
				t.Fatalf("Bind(%s) = (%v, %v), want (%v, nil)", tc.name, got, err, want)
			}
		})
	}

	for _, tc := range []struct {
		name       string
		wantField  string
		wantReason string
		modify     func(*ConsumerSpec, *js.ConsumerConfig)
	}{
		{"durable_mismatch", "Durable", "conflict", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.Durable = "OTHER" }},
		{"memory_storage", "MemoryStorage", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MemoryStorage = true }},
		{"empty_spec_subject", "FilterSubject", "conflict", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) { spec.Subject = ""; cfg.FilterSubject = "" }},
		{"filter_subject_mismatch", "FilterSubject", "conflict", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.FilterSubject = "orders.other.v1" }},
		{"filter_subjects_non_empty", "FilterSubject", "conflict", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.FilterSubjects = []string{spec.Subject} }},
		{"ack_policy_none", "AckPolicy", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckPolicy = js.AckNonePolicy }},
		{"ack_policy_all", "AckPolicy", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckPolicy = js.AckAllPolicy }},
		{"deliver_policy_new", "DeliverPolicy", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.DeliverPolicy = js.DeliverNewPolicy }},
		{"headers_only", "HeadersOnly", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.HeadersOnly = true }},
		{"inactive_threshold_set", "InactiveThreshold", "unsupported", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.InactiveThreshold = time.Minute }},
		{"zero_handler_budget", "HandlerBudget", "out_of_range", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.HandlerBudget = 0 }},
		{"negative_handler_budget", "HandlerBudget", "out_of_range", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.HandlerBudget = -time.Second }},
		{"max_deliver_zero", "MaxDeliver", "out_of_range", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 0; cfg.BackOff = nil }},
		{"backoff_exceeds_max_deliver", "BackOff", "conflict", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 1 }},
		{"max_request_bytes_negative", "MaxRequestMaxBytes", "out_of_range", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = -1 }},
		{"max_request_expires_below_1s", "MaxRequestExpires", "out_of_range", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestExpires = 500 * time.Millisecond }},
		{"ack_wait_differs_from_first_backoff", "BackOff", "conflict", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckWait = 2 * time.Second }},
		{"backoff_entry_below_budget", "BackOff", "out_of_range", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.BackOff = []time.Duration{time.Second, time.Second - time.Millisecond}
		}},
		{"ack_wait_below_budget_without_backoff", "AckWait", "out_of_range", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.BackOff = nil
			cfg.AckWait = time.Second - time.Millisecond
		}},
		{"budget_above_ack_wait_with_backoff", "BackOff", "out_of_range", func(spec *ConsumerSpec, _ *js.ConsumerConfig) {
			spec.HandlerBudget = time.Second + time.Nanosecond
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec()
			cfg := baseCfg()
			tc.modify(&spec, &cfg)
			consumer := &stubConsumer{info: &js.ConsumerInfo{Stream: spec.Stream, Config: cfg}}
			c := &Client{JS: &stubJS{consumer: consumer}}
			if _, err := c.Bind(t.Context(), spec); !errors.Is(err, ErrConsumer) {
				t.Fatalf("Bind(%s) = %v, want ErrConsumer", tc.name, err)
			} else if detail, ok := configerr.Details(err); !ok || detail.Component != "jetstream" || detail.Field != tc.wantField || detail.Reason != tc.wantReason {
				t.Fatalf("Bind(%s) diagnostic = (%+v, %t), want jetstream/%s/%s", tc.name, detail, ok, tc.wantField, tc.wantReason)
			}
		})
	}
}

func writeTestCertFiles(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	return writeClientFiles(t, time.Now().Add(time.Hour), x509.ExtKeyUsageClientAuth)
}

func writeClientFiles(t *testing.T, expiry time.Time, usage x509.ExtKeyUsage) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-client"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              expiry,
		ExtKeyUsage:           []x509.ExtKeyUsage{usage},
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.pem")
	certFile = filepath.Join(dir, "client.pem")
	keyFile = filepath.Join(dir, "client.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, certFile, keyFile
}

func startTLSStallStub(t *testing.T) (cfg Config, accepts *atomic.Int32, helloSeen <-chan struct{}) {
	t.Helper()
	caFile, certFile, keyFile := writeTestCertFiles(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var count atomic.Int32
	seen := make(chan struct{}, 1)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			count.Add(1)
			wg.Go(func() {
				defer conn.Close()
				const info = `INFO {"server_id":"stub","version":"2.15.4","proto":1,"max_payload":131072,"headers":true,"tls_required":true}` + "\r\n"
				if _, err := io.WriteString(conn, info); err != nil {
					return
				}
				var hdr [5]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x16 {
					return
				}
				select {
				case seen <- struct{}{}:
				default:
				}
				<-stop
			})
		}
	})
	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
		wg.Wait()
	})
	return Config{
		URL:         "tls://" + ln.Addr().String(),
		CAFile:      caFile,
		CertFile:    certFile,
		KeyFile:     keyFile,
		InboxPrefix: "_INBOX.example",
	}, &count, seen
}

func failedOpen(t *testing.T, ctx context.Context, cfg Config) error {
	t.Helper()
	c, err := Open(ctx, cfg)
	requireNoClient(t, c)
	return err
}

func requireNoClient(t *testing.T, c *Client) {
	t.Helper()
	if c != nil {
		if c.Conn != nil {
			t.Cleanup(c.Conn.Close)
		}
		t.Fatal("failed Open returned a non-nil client")
	}
}

type pendingDeadline struct {
	context.Context
	deadline time.Time
}

func (c pendingDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestOpenTCPDialAndTLSCancellation(t *testing.T) {
	cfg, accepts, helloSeen := startTLSStallStub(t)

	t.Run("cancel_before_connect", func(t *testing.T) {
		wantDeadline := time.Now().Add(time.Second)
		parent, stopParent := context.WithDeadline(t.Context(), wantDeadline)
		defer stopParent()
		ctx, cancel := context.WithCancel(parent)
		defer cancel()
		tcp := &net.Dialer{ControlContext: func(dial context.Context, _, _ string, _ syscall.RawConn) error {
			if deadline, ok := dial.Deadline(); !ok || !deadline.Equal(wantDeadline) {
				t.Errorf("dial deadline = %v, want %v", deadline, wantDeadline)
			}
			cancel()
			return dial.Err()
		}}
		c, err := openWithDialer(ctx, cfg, tcp, openTimeout)
		requireNoClient(t, c)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TCP cancellation = %v, want context.Canceled", err)
		}
	})

	for _, tc := range []struct {
		name  string
		cause error
		want  error
	}{
		{"socket_deadline_before_parent_timer", os.ErrDeadlineExceeded, context.DeadlineExceeded},
		{"refused_before_parent_timer", syscall.ECONNREFUSED, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			past := time.Now().Add(-time.Millisecond)
			parent := pendingDeadline{t.Context(), past}
			expiredStartup, cancelStartup := context.WithDeadline(t.Context(), past)
			defer cancelStartup()
			if err := openError(parent, expiredStartup, tc.cause); !errors.Is(err, tc.want) {
				t.Fatalf("openError(%v) = %v, want %v", tc.cause, err, tc.want)
			}
		})
	}
	if got := accepts.Load(); got != 0 {
		t.Fatalf("accepted %d connections during failed TCP dials", got)
	}

	t.Run("tls_handshake_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		var client *Client
		go func() {
			c, err := Open(ctx, cfg)
			client = c
			done <- err
		}()
		select {
		case <-helloSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("Open did not reach TLS ClientHello")
		}
		start := time.Now()
		cancel()
		err := <-done
		requireNoClient(t, client)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("TLS cancel = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("TLS cancel took %v", elapsed)
		}
	})

	t.Run("tls_handshake_internal_timeout_with_live_parent", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		c, err := openWithDialer(ctx, cfg, &net.Dialer{}, 50*time.Millisecond)
		requireNoClient(t, c)
		if ctx.Err() != nil {
			t.Fatalf("parent ended unexpectedly: %v", ctx.Err())
		}
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("internal timeout = %v, want ErrUnavailable", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("internal timeout elapsed = %v", elapsed)
		}
	})
}

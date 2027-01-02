package mailworker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type stubSender struct{}

func (stubSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{Provider: "stub", MessageID: "msg-1"}, nil
}

type pointerSender struct{}

func (*pointerSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{Provider: "stub", MessageID: "msg-1"}, nil
}

func TestRegisterReservesTimeToRecordAcceptedMail(t *testing.T) {
	w := &mailworker.Worker{
		Pool: postgrestest.ClosedPool(t), Sender: stubSender{},
		Source: mailworker.TxSource(func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("revoked"), nil
		}),
	}
	if err := w.Register(nil, 1, nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil registry: %v", err)
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(time.Second, 2*time.Second)
	if err := w.Register(r, 1, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("short persistence reserve: %v", err)
	}
	r = jobs.NewRegistry()
	if err := w.Register(r, 0, nil); err != nil {
		t.Fatal(err)
	}
	r.SetStopBudget(time.Second, 2500*time.Millisecond)
	if err := r.Validate(); err != nil {
		t.Fatalf("sufficient persistence reserve: %v", err)
	}
}

func TestMailAccessDistinguishesClosedPoolAndDeadline(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if err := mailworker.CheckAccess(t.Context(), pool); err == nil || errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("closed pool returned %v", err)
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := mailworker.CheckAccess(ctx, pool); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired startup returned %v", err)
	}
}

func TestRemoteWorkerStartupCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/mail?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		cancel()
		return context.Canceled
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	w := &mailworker.Worker{
		Pool:   pool,
		Sender: stubSender{},
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("noop"), nil
		}),
	}
	if err := mailworker.Run(ctx, w, -1, nil, nil); !errors.Is(err, jobs.ErrConfig) || ctx.Err() != nil {
		t.Fatalf("invalid worker count returned %v, context %v", err, ctx.Err())
	}
	if err := mailworker.Run(ctx, w, 1, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("startup canceled during access check returned %v", err)
	}
}

func TestWorkerValidation(t *testing.T) {
	if err := (&mailworker.Worker{}).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty worker returned %v, want ErrRegistry", err)
	}
	if _, err := mailworker.Assemble(t.Context(), nil, -1, nil, nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("Assemble(nil, -1) returned %v, want ErrRegistry", err)
	}
	dummyPool := &pgxpool.Pool{}
	remote := mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Cancel("noop"), nil
	})
	local := mailworker.TxSource(func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Cancel("revoked"), nil
	})
	cases := []struct {
		name string
		w    *mailworker.Worker
		ok   bool
	}{
		{
			name: "missing_sender_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Source: local},
			ok:   false,
		},
		{
			name: "typed_nil_sender_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: (*pointerSender)(nil), Source: local},
			ok:   false,
		},
		{
			name: "pointer_sender_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: &pointerSender{}, Source: local},
			ok:   true,
		},
		{
			name: "no_source_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}},
			ok:   false,
		},
		{
			name: "transactional_source_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: local},
			ok:   true,
		},
		{
			name: "remote_source_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: remote},
			ok:   true,
		},
		{
			name: "nil_remote_callback_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: mailworker.RemoteSource(nil)},
			ok:   false,
		},
		{
			name: "nil_transactional_callback_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: mailworker.TxSource(nil)},
			ok:   false,
		},
		{
			name: "negative_delivery_age_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: local, MaxDeliveryAge: -time.Second},
			ok:   false,
		},
		{
			name: "negative_prepare_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: remote, PrepareTimeout: -time.Millisecond},
			ok:   false,
		},
		{
			name: "excessive_prepare_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: remote, PrepareTimeout: 4 * time.Second},
			ok:   false,
		},
		{
			name: "excessive_send_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Source: remote, SendTimeout: 8 * time.Second},
			ok:   false,
		},
		{
			name: "combined_timeout_over_budget_rejected",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Sender:         stubSender{},
				Source:         remote,
				PrepareTimeout: 1500*time.Millisecond + time.Nanosecond,
				SendTimeout:    7 * time.Second,
			},
			ok: false,
		},
		{
			name: "combined_timeout_at_budget_valid",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Sender:         stubSender{},
				Source:         remote,
				PrepareTimeout: 2500 * time.Millisecond,
				SendTimeout:    6 * time.Second,
			},
			ok: true,
		},
		{
			name: "default_prepare_with_max_send_valid",
			w: &mailworker.Worker{
				Pool: dummyPool, Sender: stubSender{}, Source: remote, SendTimeout: 7 * time.Second,
			},
			ok: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.ValidateWorker()
			if tc.ok && err != nil {
				t.Fatalf("ValidateWorker() = %v, want nil", err)
			}
			if !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("ValidateWorker() = %v, want jobs.ErrRegistry", err)
			}
		})
	}
}

func TestOnlyExplicitCancellationStopsDelivery(t *testing.T) {
	if _, ok := (mailworker.Prepared{}).CancelReason(); ok {
		t.Fatal("empty preparation cancelled delivery")
	}
	if reason, ok := mailworker.Cancel("").CancelReason(); !ok || reason != "" {
		t.Fatal("explicit cancellation lost")
	}
}

func TestInvalidDeliveryIDCancelsJob(t *testing.T) {
	w := &mailworker.Worker{
		Pool:   &pgxpool.Pool{},
		Sender: stubSender{},
		Source: mailworker.RemoteSource(func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("noop"), nil
		}),
	}
	if err := w.Work(t.Context(), nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("Work(nil) = %v, want jobs.ErrRegistry", err)
	}
	if next := w.NextRetry(nil); !next.IsZero() {
		t.Fatalf("NextRetry(nil) = %v, want zero", next)
	}
	err := w.Work(t.Context(), &river.Job[mailenqueue.Args]{Args: mailenqueue.Args{DeliveryID: "not-a-uuid"}})
	cancelErr, ok := errors.AsType[*river.JobCancelError](err)
	if !ok || !errors.Is(cancelErr, mail.ErrPermanent) {
		t.Fatalf("Work() = %v, want JobCancel(ErrPermanent)", err)
	}
}

func TestResolveWorkerCountAndReasonErrors(t *testing.T) {
	for _, tc := range []struct {
		configured, want int
		wantErr          error
	}{
		{0, 2, nil},
		{river.QueueNumWorkersMax, river.QueueNumWorkersMax, nil},
		{-1, 0, jobs.ErrConfig},
		{river.QueueNumWorkersMax + 1, 0, jobs.ErrConfig},
	} {
		if got, err := mailworker.ResolveWorkerCount(tc.configured); got != tc.want || !errors.Is(err, tc.wantErr) {
			t.Fatalf("ResolveWorkerCount(%d) = (%d, %v), want (%d, %v)", tc.configured, got, err, tc.want, tc.wantErr)
		}
	}
	rl := &mail.RateLimitError{RetryAfter: 3 * time.Second}
	if !errors.Is(rl, mail.ErrRateLimited) || rl.JobReason() != mail.ErrRateLimited.Error() {
		t.Fatalf("RateLimitError mismatch: %v", rl)
	}
	for _, err := range []jobs.ReasonError{mailworker.ErrRenderFailed, mailworker.ErrRecipientMissing, mailworker.ErrSourceUnavailable} {
		if err.JobReason() == "" || err.Error() != err.JobReason() {
			t.Fatalf("invalid reason error: Error=%q JobReason=%q", err.Error(), err.JobReason())
		}
	}
	if err := mailworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want jobs.ErrAccess", err)
	}
}

func TestDeliveryRender(t *testing.T) {
	set := new(mailtemplate.Set)
	ref := mail.TemplateRef{Name: "order_confirmation", Version: 2}
	if err := set.Add(ref, mailtemplate.Parts{
		Subject: "Order {{.ID}}",
		Text:    "Order {{.ID}}",
		HTML:    "<p>{{.ID}}</p>",
	}); err != nil {
		t.Fatal(err)
	}
	d := mailworker.Delivery{
		ID:         "019ff8c0-7248-795e-8260-53bec31e66a1",
		SourceKind: "order",
		SourceID:   "019ff8c0-7248-795e-8260-53bec31e66a2",
		Template:   ref,
	}
	prepared, err := d.Render(set, "buyer@example.test", map[string]string{"ID": "A<1>"})
	if err != nil {
		t.Fatalf("Render() = %v", err)
	}
	msg, err := prepared.Message(d)
	if err != nil {
		t.Fatalf("Message() = %v", err)
	}
	if msg.DeliveryID != d.ID || msg.To != "buyer@example.test" ||
		msg.Subject != "Order A<1>" || msg.Text != "Order A<1>" || msg.HTML != "<p>A&lt;1&gt;</p>" ||
		msg.TemplateName != ref.Name || msg.TemplateVersion != ref.Version {
		t.Fatalf("unexpected message: %+v", msg)
	}
	unknown := d
	for _, reply := range []string{"Support <help@example.test>", `"customer support"@example.test`} {
		withReply, err := prepared.WithReplyTo(reply).Message(d)
		if err != nil || withReply.ReplyTo != reply {
			t.Fatalf("valid reply mailbox: %v, got %q", err, withReply.ReplyTo)
		}
	}
	if _, err := prepared.WithReplyTo("bad\r\naddress").Message(d); !errors.Is(err, mailworker.ErrRenderFailed) {
		t.Fatalf("invalid reply mailbox: %v", err)
	}
	unknown.Template.Version = 3
	if _, err := unknown.Render(set, "buyer@example.test", map[string]string{"ID": "A"}); !errors.Is(err, mailtemplate.ErrUnknown) {
		t.Fatalf("unknown template returned %v, want ErrUnknown", err)
	}
	if _, err := d.Render(set, "buyer@example.test", map[string]string{}); !errors.Is(err, mailtemplate.ErrInvalid) {
		t.Fatalf("missing template field returned %v, want ErrInvalid", err)
	}
	for name, nonReady := range map[string]mailworker.Prepared{
		"zero":   {},
		"cancel": mailworker.Cancel("revoked"),
		"retry":  mailworker.Retry(mail.ErrRetryable),
	} {
		if _, err := nonReady.Message(d); !errors.Is(err, mailworker.ErrRenderFailed) {
			t.Fatalf("%s Prepared.Message() = %v, want ErrRenderFailed", name, err)
		}
	}
}

//go:build integration

package database_test

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/mail/mailjob"
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/mail/mailtemplate"
	"example.com/backend/internal/platform/mail/mailworker"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/inbox"
	"example.com/backend/internal/platform/messaging/inbox/inboxmail"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/tests/fixtures/pgtest"
	pb "example.com/backend/tests/integration/shipments/gen/shipmentsv1"
)

type parcelSource struct {
	pb.UnimplementedShipmentServiceServer
	id string
}

func (s parcelSource) GetShipment(ctx context.Context, req *pb.GetShipmentRequest) (*pb.GetShipmentResponse, error) {
	if req.GetId() != s.id || len(metadata.ValueFromIncomingContext(ctx, "authorization")) != 0 {
		return nil, errors.New("unexpected shipment or user token")
	}
	return &pb.GetShipmentResponse{Id: s.id, Description: "Books"}, nil
}

func TestParcelMailOwnership(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	snapshot := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(platformSchema(t, path))}
	}
	base := func() fstest.MapFS {
		return fstest.MapFS{
			"00001_river.sql": snapshot("jobs/jobsmigrate/schema.sql"),
			"00002_mail.sql":  snapshot("mail/mailenqueue/schema.sql"),
		}
	}
	parcel := uuid.NewV7().String()
	notice := func(key string, at time.Time) mailenqueue.Spec {
		return mailenqueue.Spec{
			DeliveryKey: key, SourceKind: "parcel", SourceID: parcel,
			Template: mail.TemplateRef{Name: "issued", Version: 1}, SendBy: at.Add(time.Hour),
		}
	}
	ready := func(description string) mailworker.Prepared {
		return mailworker.Ready("desk@example.test", mailtemplate.Rendered{
			Subject: "Issued", Text: description, HTML: "<p>Issued</p>",
		})
	}

	t.Run("local_requires_new_delivery", func(t *testing.T) {
		cluster.Prepare(t, "warehouse", "app,worker")
		plan := mailmigrate.AppProducer("warehouse", migrate.Input{FS: base()}, migrate.Input{FS: fstest.MapFS{
			"00003_jobs_app.sql": snapshot("jobs/jobsmigrate/enqueue_app.sql"),
			"00004_mail_app.sql": snapshot("mail/mailenqueue/enqueue_app.sql"),
		}})
		plan.Config = cluster.Config("warehouse_migrator")
		_, err := migrate.Run(ctx, plan)
		check(t, err)
		app := openPool(t, cluster, "warehouse_app")
		var notify func(context.Context, pgx.Tx, string) error
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			var err error
			notify, err = mailjob.Attach(life, app, notice)
			return err
		})
		check(t, err)
		defer func() { check(t, resources.Close(ctx)) }()
		check(t, resources.CheckAccess(ctx))
		issue := func(tx pgx.Tx) error { return notify(ctx, tx, parcel) }
		check(t, pgx.BeginFunc(ctx, app, issue))
		if err := pgx.BeginFunc(ctx, app, issue); !errors.Is(err, mailjob.ErrDeliveryConflict) || !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("duplicate local issue returned %v", err)
		}
		check(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error { return notify(ctx, tx, uuid.NewV7().String()) }))
		admin := connect(t, cluster.AdminDSN("warehouse"))
		check(t, pgx.BeginFunc(ctx, app, func(tx pgx.Tx) error { return notify(ctx, tx, "lost-reply") }))
		sql(t, admin, `UPDATE app.mail_deliveries SET created_at=now()-interval '25 hours'
			WHERE delivery_key='lost-reply'`)
		local := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { return nil },
			PrepareTx: func(_ context.Context, _ pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
				if d.SourceKind != "parcel" || d.SourceID != parcel || d.DeliveryKey == "" {
					return mailworker.Cancel("wrong_source"), nil
				}
				return ready("Books"), nil
			},
		}
		pool := openPool(t, cluster, "warehouse_worker")
		runParcelWorker(t, admin, 2, func(ctx context.Context, cfg resend.Config) error {
			return local.RunWithConfig(ctx, pool, resendworker.Config{Mail: cfg})
		})
		assertSQL(t, ctx, admin, `SELECT status='cancelled' AND last_error_code='expired' AND send_by>now()
			FROM app.mail_deliveries WHERE delivery_key='lost-reply'`)
	})

	t.Run("split_accepts_matching_delivery", func(t *testing.T) {
		cluster.Prepare(t, "dispatch", "worker")
		files := base()
		files["00003_inbox.sql"] = snapshot("messaging/inbox/schema.sql")
		files["00004_mail_worker.sql"] = snapshot("mail/mailenqueue/enqueue_worker.sql")
		plan := mailmigrate.WorkerProducer("dispatch", migrate.Input{FS: files}).WithChecks(migrate.Inbox())
		plan.Config = cluster.Config("dispatch_migrator")
		_, err := migrate.Run(ctx, plan)
		check(t, err)
		pool := openPool(t, cluster, "dispatch_worker")
		admin := connect(t, cluster.AdminDSN("dispatch"))
		binding := event.Subject("parcel.issued.v1")
		deliveries, err := inboxmail.New("dispatch", func(msg event.Message) (event.Identity, time.Time, error) {
			id, req, err := binding.DecodeProto[pb.GetShipmentRequest](msg)
			if err != nil || id.Entity != parcel || req.GetId() != parcel {
				return event.Identity{}, time.Time{}, event.ErrInvalid
			}
			return id, id.OccurredAt, nil
		}, func(when time.Time) mailenqueue.Spec {
			return notice(parcel, when)
		})
		check(t, err)
		check(t, inboxmail.CheckAccess(ctx, pool))
		var msg inbox.Delivery
		first := time.Now().UTC().Truncate(time.Microsecond)
		for i := uint64(1); i <= 2; i++ {
			o := event.Occurrence{Entity: parcel, Revision: 1, OccurredAt: first.Add(time.Duration(i-1) * time.Minute)}
			encoded, err := binding.EncodeProto(uuid.NewV7().String(), o, &pb.GetShipmentRequest{Id: parcel})
			check(t, err)
			msg = inbox.Delivery{LogicalConsumer: "dispatch", Stream: "PARCELS", Generation: "g1", Sequence: i, Message: encoded}
			check(t, inbox.Process(ctx, pool, msg, deliveries.Handler()))
		}
		check(t, inbox.Process(ctx, pool, msg, deliveries.Handler()))
		assertSQL(t, ctx, admin, `SELECT (SELECT count(*)=2 FROM app.inbox)
			AND (SELECT count(*)=1 FROM app.river_job) AND count(*)=1 AND bool_and(send_by=$1) FROM app.mail_deliveries`, first.Add(time.Hour))
		t.Run("recovery_checks_decoded_identity", func(t *testing.T) {
			recorded, err := event.Parse(msg.Message)
			check(t, err)
			stale, err := inboxmail.New("dispatch", func(event.Message) (event.Identity, time.Time, error) {
				return recorded, recorded.OccurredAt, nil
			}, func(when time.Time) mailenqueue.Spec { return notice(parcel, when) })
			check(t, err)
			next := msg
			next.Sequence++
			next.Message, err = binding.EncodeProto(uuid.NewV7().String(), recorded.Occurrence, &pb.GetShipmentRequest{Id: parcel})
			check(t, err)
			check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
				if found, err := stale.Match(ctx, tx, msg); err != nil || !found {
					t.Fatalf("recorded event: found=%t err=%v", found, err)
				}
				if found, err := stale.Match(ctx, tx, next); found || !errors.Is(err, inbox.ErrConflict) {
					t.Fatalf("different event with stale identity: found=%t err=%v", found, err)
				}
				return nil
			}))
		})
		sql(t, admin, `WITH old AS (
			INSERT INTO app.mail_deliveries (delivery_id, delivery_key, source_kind, source_id, template_name, template_version, created_at, send_by)
			SELECT gen_random_uuid(), 'late', source_kind, source_id, template_name, template_version, now()-interval '25 hours', send_by
			FROM app.mail_deliveries RETURNING delivery_id)
			INSERT INTO app.river_job (kind, queue, args, max_attempts)
			SELECT 'mail_send_v1','mail',jsonb_build_object('delivery_id',delivery_id),1 FROM old`)

		dir := peertest.WriteStandardPKI(t, time.Now(), "dispatch.test")
		creds, err := peertest.TLSFiles(dir, "server").ServerCredentials([]string{"dispatch.test"})
		check(t, err)
		addr := peertest.StartServer(t, func(s *grpc.Server) {
			pb.RegisterShipmentServiceServer(s, parcelSource{id: parcel})
		}, grpc.Creds(creds))
		cmd := resendremote.Command("dispatch", "worker.yaml", "warehouse", pb.NewShipmentServiceClient,
			func(ctx context.Context, source pb.ShipmentServiceClient, d mailworker.Delivery) (mailworker.Prepared, error) {
				if d.SourceKind != "parcel" || d.DeliveryKey != parcel {
					t.Error("unexpected remote preparation")
					return mailworker.Cancel("wrong_source"), nil
				}
				reply, err := source.GetShipment(ctx, &pb.GetShipmentRequest{Id: d.SourceID})
				if err != nil {
					return mailworker.Prepared{}, err
				}
				if reply.GetId() != d.SourceID {
					return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
				}
				return ready(reply.GetDescription()), nil
			})
		runParcelWorker(t, admin, 1, func(ctx context.Context, sender resend.Config) error {
			var cfg resendremote.Config
			cfg.Mail = sender
			cfg.Source = resendremote.SourceConfig{Target: addr, ServerName: "server.test", TimeoutMillis: 1000}
			cfg.WorkloadTLS = peertest.TLSFiles(dir, "dispatch.test")
			return (jobs.Runner{}).RunWithPool(ctx, pool, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
				assemble, err := cmd.Prepare(startup, cfg, life)
				if err != nil {
					return nil, err
				}
				return assemble(startup, pool, life)
			})
		})
		assertSQL(t, ctx, admin, `SELECT status='cancelled' AND last_error_code='expired' AND send_by>now()
			FROM app.mail_deliveries WHERE delivery_key='late'`)
		sql(t, admin, "DELETE FROM app.river_job WHERE state='completed'")
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if found, err := deliveries.Match(ctx, tx, msg); err != nil || !found {
				t.Fatalf("after job cleanup: found=%t err=%v", found, err)
			}
			return nil
		}))
	})
}

func runParcelWorker(t *testing.T, admin *pgx.Conn, expected int32, run func(context.Context, resend.Config) error) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		if req.Header.Get("Idempotency-Key") == "" {
			t.Error("missing delivery key")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"accepted"}`))
	}))
	defer srv.Close()
	dir := t.TempDir()
	cfg := resend.Config{BaseURL: srv.URL, From: "warehouse@example.test", APIKeyFile: filepath.Join(dir, "api.key"), CAFile: filepath.Join(dir, "ca.crt")}
	check(t, os.WriteFile(cfg.APIKeyFile, []byte("re_test_key"), 0o600))
	check(t, os.WriteFile(cfg.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg) }()
	defer func() {
		stop()
		check(t, <-done)
		if calls.Load() != expected {
			t.Fatalf("provider calls=%d, want %d", calls.Load(), expected)
		}
	}()
	pgtest.AwaitSQL(t, admin, 15*time.Second, 25*time.Millisecond, `SELECT count(*) FILTER (WHERE status='sent')=$1
		AND (SELECT bool_and(state='completed') FROM app.river_job) FROM app.mail_deliveries`, expected)
}

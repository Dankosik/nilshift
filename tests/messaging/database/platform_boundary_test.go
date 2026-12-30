//go:build integration

package database_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
)

type followUp struct{ EventID string }

func (followUp) Kind() string { return "follow_up_v1" }

func TestPlatformBoundaries(t *testing.T) {
	pg := pgtest.Start(t)
	t.Run("publication_decisions", func(t *testing.T) { testPublicationDecisions(t, pg) })
	t.Run("receipt_checks", func(t *testing.T) { testReceiptChecks(t, pg) })
	t.Run("receipt_replay", func(t *testing.T) { testReceiptReplay(t, pg) })
	t.Run("peer_pool_drain", func(t *testing.T) { testPeerPoolDrain(t, pg) })
}

func testPublicationDecisions(t *testing.T, pg *pgtest.Cluster) {
	pg.Provision(t, fixture+"/orders")
	pg.Prepare(t, "forwarder", "worker")
	_, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "forwarder", Roles: []string{"worker"}, Config: pg.Config("forwarder_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_inbox.sql": {Data: []byte(platformSchema(t, "inbox/consume/schema.sql"))},
			"00002_river.sql": {Data: []byte(platformSchema(t, "jobs/migrate/schema.sql"))},
		}},
		River: jobsmigrate.WorkerOnly(),
	}.WithChecks(migrate.Inbox()))
	check(t, err)

	for _, tc := range []struct {
		owner, writer, stream string
		subjects              []string
	}{
		{"orders", "orders_app", "ORDERS", []string{"orders.drafted.v1", "orders.amended.v1"}},
		{"forwarder", "forwarder_worker", "RECEIPTS", []string{"receipts.created.v1"}},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			admin := connect(t, pg.AdminDSN(tc.owner))
			sql(t, admin, "CREATE TABLE app.accepted (id int PRIMARY KEY); GRANT SELECT, INSERT ON app.accepted TO "+tc.writer)
			writer := connect(t, pg.DSN(tc.writer))
			pool := openPool(t, pg, tc.owner+"_worker")
			writerPool := pool
			if tc.writer != tc.owner+"_worker" {
				writerPool = openPool(t, pg, tc.writer)
			}
			var inserter *river.Client[pgx.Tx]
			resources, err := proc.Assemble(func(life *proc.Scope) error {
				var err error
				inserter, err = producer.Attach(life, writerPool)
				return err
			})
			check(t, err)
			defer func() { check(t, resources.Close(ctx)) }()
			check(t, resources.CheckAccess(ctx))
			bindings := make([]event.Subject, 0, len(tc.subjects))
			for _, subject := range tc.subjects {
				bindings = append(bindings, event.Subject(subject))
			}
			type recordedPublication struct {
				recording outbox.PublicationRef
				binding   event.Subject
			}
			recordings := make(map[string]recordedPublication)
			save := func(ctx context.Context, tx pgx.Tx) error {
				tag, err := tx.Exec(ctx, "INSERT INTO app.accepted VALUES (1) ON CONFLICT DO NOTHING")
				if err != nil || tag.RowsAffected() == 0 {
					return err
				}
				for _, binding := range bindings {
					o := event.Occurrence{Entity: "1", Revision: 1, OccurredAt: time.Now()}
					msg, err := binding.Encode(uuid.NewV7().String(), o, []byte{10, 1, 65})
					if err != nil {
						return err
					}
					recorded, err := outbox.RecordTx(ctx, tx, inserter, tc.stream, msg)
					if err != nil {
						return err
					}
					recordings[recorded.EventID] = recordedPublication{recording: recorded, binding: binding}
				}
				return nil
			}
			record := func() error {
				return pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return save(ctx, tx) })
			}
			if tc.owner == "forwarder" {
				assert(t, writer, "SELECT to_regrole('forwarder_app') IS NULL AND has_column_privilege('app.river_job','kind','UPDATE')")
				o := event.Occurrence{Entity: "order", Revision: 1, OccurredAt: time.Now()}
				input, err := event.Subject("orders.drafted.v1").Encode(uuid.NewV7().String(), o, []byte("order"))
				check(t, err)
				d := inbox.Delivery{Message: input, LogicalConsumer: "forward", Stream: "ORDERS", Generation: "g1", Sequence: 1}
				handler := inbox.Handle("forward", func(m event.Message) (event.Identity, followUp, error) {
					id, err := event.Parse(m)
					return id, followUp{EventID: id.ID}, err
				}, func(work context.Context, tx pgx.Tx, _ inbox.Delivery, _ event.Identity, job followUp) error {
					if _, err := inserter.InsertTx(work, tx, job, nil); err != nil {
						return err
					}
					return save(work, tx)
				})
				record = func() error { return inbox.Process(ctx, pool, d, handler) }
			}
			func() {
				sql(t, admin, "REVOKE INSERT (args) ON app.river_job FROM "+tc.writer)
				defer sqlCleanup(t, admin, "GRANT INSERT (args) ON app.river_job TO "+tc.writer)
				if !errors.Is(resources.CheckAccess(ctx), postgres.ErrTarget) {
					t.Fatal("producer ready without permission to insert arguments")
				}
				if record() == nil {
					t.Fatal("publication without permission committed")
				}
				if tc.owner == "forwarder" {
					assertSQL(t, ctx, admin, "SELECT NOT EXISTS(TABLE app.inbox)")
				}
				assertSQL(t, ctx, admin, "SELECT NOT EXISTS(TABLE app.accepted) AND NOT EXISTS(TABLE app.river_job)")
			}()
			check(t, resources.CheckAccess(ctx))
			check(t, record())
			check(t, record())
			if tc.owner == "forwarder" {
				assertSQL(t, ctx, admin, "SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.river_job WHERE kind='follow_up_v1')")
			}
			assertSQL(t, ctx, admin, `SELECT (SELECT count(*)=1 FROM app.accepted) AND
				(SELECT count(*)=$1 FROM app.river_job WHERE queue='publish')`, len(bindings))

			type published struct {
				stream, subject string
				data            []byte
				seq             uint64
			}
			var mu sync.Mutex
			var nextSeq uint64
			sent := map[string]published{}
			registry := jobs.NewRegistry()
			jobs.RegisterWorker(registry, 1, &relay.Worker{
				Pool: pool,
				Verify: func(_ context.Context, _ *pgxpool.Pool, pub outbox.Publication) error {
					recorded := recordings[pub.ID]
					if recorded.recording != pub.Ref || pub.Stream != tc.stream || pub.Subject != string(recorded.binding) || pub.Entity != "1" || pub.Revision != 1 {
						return outbox.ErrInvalid
					}
					return nil
				},
				Publish: func(_ context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
					mu.Lock()
					defer mu.Unlock()
					nextSeq++
					sent[msg.Header.Get("Nats-Msg-Id")] = published{stream, msg.Subject, bytes.Clone(msg.Data), nextSeq}
					return &js.PubAck{Stream: stream, Sequence: nextSeq}, nil
				},
			})
			if tc.owner == "forwarder" {
				jobs.DeclareKind[followUp](registry, river.QueueDefault)
			}
			run, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- jobs.Run(run, pool, registry) }()
			stopWorker := sync.OnceFunc(func() {
				stop()
				check(t, <-done)
			})
			defer stopWorker()
			pgtest.AwaitSQL(t, admin, 15*time.Second, 25*time.Millisecond,
				"SELECT count(*)=$1 FROM app.river_job WHERE queue='publish' AND state='completed'", len(bindings))
			stopWorker()

			rows, err := admin.Query(ctx, `SELECT args,(metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE queue='publish'`)
			check(t, err)
			type confirmation struct {
				Publication outbox.PublishEvent
				Sequence    uint64
			}
			confirmations, err := pgx.CollectRows(rows, pgx.RowToStructByPos[confirmation])
			check(t, err)
			if len(confirmations) != len(bindings) {
				t.Fatalf("got %d publication confirmations for %d bindings", len(confirmations), len(bindings))
			}
			for _, c := range confirmations {
				id, _, err := event.Decode(c.Publication.Data)
				check(t, err)
				got, ok := sent[c.Publication.EventID]
				if !ok || c.Sequence == 0 || c.Sequence != got.seq || got.stream != tc.stream ||
					got.subject != id.Subject || !bytes.Equal(got.data, c.Publication.Data) {
					t.Fatalf("job confirmation %+v differs from published record %+v", c, got)
				}
			}
		})
	}
}

func testReceiptChecks(t *testing.T, pg *pgtest.Cluster) {
	pg.Prepare(t, "calcchecks", "app")
	admin := connect(t, pg.AdminDSN("calcchecks"))
	sql(t, admin, platformSchema(t, "idempotency", "schema.sql"))
	cfg := pg.Config("calcchecks_app")
	cfg.MaxConns = 1
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	pool, err := postgres.NewPool(ctx, "calcchecks", cfg)
	check(t, err)
	defer pool.Close()
	check(t, command.CheckSchema(ctx, pool))
	check(t, command.CheckAccess(ctx, pool))
	_, err = pool.Exec(ctx, "SET default_transaction_read_only = on")
	check(t, err)
	check(t, idempotency.CheckLookupAccess(ctx, pool))
	if !errors.Is(command.CheckAccess(ctx, pool), postgres.ErrTarget) {
		t.Fatal("writer ready on a read-only session")
	}
	_, err = pool.Exec(ctx, "RESET default_transaction_read_only")
	check(t, err)
	check(t, command.CheckAccess(ctx, pool))
	sql(t, admin, "REVOKE INSERT ON app.request_receipt FROM calcchecks_app")
	check(t, idempotency.CheckLookupAccess(ctx, pool))
	if !errors.Is(command.CheckAccess(ctx, pool), postgres.ErrTarget) {
		t.Fatal("writer ready without receipt insert")
	}
	sql(t, admin, "GRANT INSERT ON app.request_receipt TO calcchecks_app")
	check(t, command.CheckAccess(ctx, pool))
	sql(t, admin, "REVOKE SELECT ON app.request_receipt FROM calcchecks_app")
	if !errors.Is(command.CheckAccess(ctx, pool), postgres.ErrTarget) {
		t.Fatal("writer ready without replay access")
	}
	sql(t, admin, "GRANT SELECT ON app.request_receipt TO calcchecks_app")
	check(t, command.CheckAccess(ctx, pool))
	sql(t, admin, "ALTER TABLE app.request_receipt SET UNLOGGED")
	if !errors.Is(command.CheckSchema(ctx, pool), postgres.ErrTarget) {
		t.Fatal("accepted unlogged receipts")
	}
	sql(t, admin, "ALTER TABLE app.request_receipt SET LOGGED")
	check(t, command.CheckSchema(ctx, pool))
	sql(t, admin, `ALTER TABLE app.request_receipt RENAME TO original_receipt;
		CREATE TABLE app.request_receipt (LIKE app.original_receipt INCLUDING ALL) PARTITION BY LIST (tenant_id);
		CREATE UNLOGGED TABLE app.volatile_receipts PARTITION OF app.request_receipt DEFAULT;
		GRANT SELECT, INSERT ON app.request_receipt TO calcchecks_app`)
	if !errors.Is(command.CheckSchema(ctx, pool), postgres.ErrTarget) {
		t.Fatal("accepted a permanent parent with unlogged receipt storage")
	}
	sql(t, admin, "DROP TABLE app.request_receipt; ALTER TABLE app.original_receipt RENAME TO request_receipt")
	check(t, command.CheckSchema(ctx, pool))
	sql(t, admin, "ALTER TABLE app.request_receipt ALTER COLUMN response DROP NOT NULL")
	sql(t, admin, "ALTER TABLE app.request_receipt ADD CONSTRAINT required_response NOT NULL response NOT VALID")
	if !errors.Is(command.CheckSchema(ctx, pool), postgres.ErrTarget) {
		t.Fatal("accepted unvalidated receipt response")
	}
	sql(t, admin, "ALTER TABLE app.request_receipt VALIDATE CONSTRAINT required_response")
	check(t, command.CheckSchema(ctx, pool))
	sql(t, admin, "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey")
	if !errors.Is(command.CheckSchema(ctx, pool), postgres.ErrTarget) {
		t.Fatal("accepted receipts without an election key")
	}
	sql(t, admin, `ALTER TABLE app.request_receipt ADD PRIMARY KEY
		(tenant_id, principal_id, operation, idempotency_key) DEFERRABLE INITIALLY IMMEDIATE`)
	if !errors.Is(command.CheckSchema(ctx, pool), postgres.ErrTarget) {
		t.Fatal("accepted deferred receipt arbitration")
	}
	assert(t, admin, "SELECT NOT EXISTS(TABLE app.request_receipt)")
}

func testReceiptReplay(t *testing.T, pg *pgtest.Cluster) {
	pg.Prepare(t, "calcreplay", "app")
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	observer := connect(t, pg.AdminDSN("calcreplay"))
	sql(t, observer, platformSchema(t, "idempotency", "schema.sql"))
	sql(t, observer, `CREATE TABLE app.effects (quantity integer NOT NULL); GRANT INSERT ON app.effects TO calcreplay_app`)
	gate := pg.Gate(t, "calcreplay_app")
	defer gate.Drop()
	writer, err := postgres.NewPool(ctx, "calcreplay", gate.Config)
	check(t, err)
	t.Cleanup(writer.Close)
	peer, err := pgxpool.New(ctx, pg.DSN("calcreplay_app"))
	check(t, err)
	t.Cleanup(peer.Close)
	check(t, idempotency.CheckLookupAccess(ctx, peer))
	func() {
		sql(t, observer, `REVOKE SELECT ON app.request_receipt FROM calcreplay_app;
			GRANT SELECT (tenant_id, principal_id, idempotency_key, comparison_version,
				intent, response_version, http_status, response, accepted_at) ON app.request_receipt TO calcreplay_app`)
		defer sqlCleanup(t, observer, "GRANT SELECT ON app.request_receipt TO calcreplay_app")
		check(t, peer.Ping(ctx))
		if idempotency.CheckLookupAccess(ctx, peer) == nil {
			t.Fatal("replay admitted without access to the operation column")
		}
	}()
	check(t, idempotency.CheckLookupAccess(ctx, peer))

	scope := idempotency.Scope{TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Operation: "reserve", Key: uuid.New().String()}
	type intent struct {
		Quantity int `json:"quantity"`
	}
	format := idempotency.JSON[intent, jsontext.Value]{ComparisonVersion: 2, ResponseVersion: 3, HTTPStatus: 201}
	candidate := idempotency.Receipt{
		ComparisonVersion: 2, Intent: jsontext.Value(`{"quantity":1}`),
		ResponseVersion: 3, HTTPStatus: 201, Response: jsontext.Value(`"accepted"`),
	}
	begin := func() pgx.Tx {
		tx, err := writer.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		check(t, err)
		t.Cleanup(func() { _ = postgres.Rollback(ctx, tx) })
		_, inserted, _, err := idempotency.SaveTx(ctx, tx, scope, candidate)
		check(t, err)
		if !inserted {
			t.Fatal("fresh reservation lost the election")
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.effects VALUES (1)")
		check(t, err)
		return tx
	}
	reader := oteltest.RecordMetrics(t)
	check(t, postgres.Rollback(ctx, begin()))
	assertSQL(t, ctx, observer, "SELECT NOT EXISTS(TABLE app.effects) AND NOT EXISTS(TABLE app.request_receipt)")
	winner := begin()
	if _, recorded := oteltest.CollectMetrics(t, reader)["idempotency_outcomes_total"]; recorded {
		t.Fatal("receipt insert reported a command outcome before commit")
	}
	if _, err := idempotency.Lookup(ctx, peer, scope); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("uncommitted receipt visible to another replica")
	}
	type result struct {
		saved    idempotency.Receipt
		inserted bool
		err      error
	}
	competeCtx, cancelCompete := context.WithCancel(ctx)
	var competeWG sync.WaitGroup
	defer func() {
		cancelCompete()
		competeWG.Wait()
	}()
	compete := func(runCtx context.Context, quantity int) <-chan result {
		attempt, err := format.Encode(intent{Quantity: quantity}, jsontext.Value(`"other"`))
		check(t, err)
		done := make(chan result, 1)
		competeWG.Go(func() {
			tx, err := peer.BeginTx(runCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				done <- result{err: err}
				return
			}
			defer func() { _ = postgres.Rollback(runCtx, tx) }()
			saved, inserted, _, err := idempotency.SaveTx(runCtx, tx, scope, attempt)
			done <- result{saved, inserted, err}
		})
		return done
	}
	wait, cancel := context.WithCancel(competeCtx)
	defer cancel()
	equal, changed, canceled := compete(competeCtx, 1), compete(competeCtx, 2), compete(wait, 1)
	pgtest.AwaitSQL(t, observer, 10*time.Second, 10*time.Millisecond,
		`SELECT count(*)=3 FROM pg_locks WHERE NOT granted AND locktype='transactionid'`)
	cancel()
	if got := <-canceled; !errors.Is(got.err, context.Canceled) || got.inserted || got.saved.Response != nil {
		t.Fatalf("canceled waiter got %+v", got)
	}
	gate.Hold()
	commitCtx, cancelCommit := context.WithCancel(ctx)
	commit := make(chan error, 1)
	var commitWG sync.WaitGroup
	commitWG.Go(func() { commit <- postgres.Commit(commitCtx, winner) })
	defer func() {
		cancelCommit()
		gate.Drop()
		commitWG.Wait()
	}()
	gate.Wait(t)
	const once = `SELECT (SELECT count(*)=1 AND sum(quantity)=1 FROM app.effects)
		AND (SELECT count(*)=1 FROM app.request_receipt)`
	assertSQL(t, ctx, observer, once)
	gate.Drop()
	if err := <-commit; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("lost COMMIT reply got %v", err)
	}
	commitWG.Wait()
	accepted := func(got idempotency.Receipt) bool {
		original, err := format.DecodeIntent(got)
		return err == nil && original.Quantity == 1 && got.HTTPStatus == 201 && got.ResponseVersion == 3 && string(got.Response) == `"accepted"`
	}
	if got := <-equal; got.err != nil || got.inserted || !accepted(got.saved) {
		t.Fatalf("replay got %+v", got)
	}
	if got := <-changed; got.err != nil || got.inserted || !accepted(got.saved) {
		t.Fatalf("conflicting retry got %+v", got)
	}
	restarted := openPool(t, pg, "calcreplay_app")
	got, err := idempotency.Lookup(ctx, restarted, scope)
	check(t, err)
	if !accepted(got) {
		t.Fatal("independent replica did not recover the stored result")
	}
	for _, other := range []idempotency.Scope{
		{TenantID: uuid.New().String(), PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: uuid.New().String(), Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: "release", Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: uuid.New().String()},
	} {
		if _, err := idempotency.Lookup(ctx, restarted, other); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("receipt escaped its authorized scope")
		}
	}
	assertSQL(t, ctx, observer, once)

	for _, tc := range []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"exec", pgx.QueryExecModeExec},
		{"simple_protocol", pgx.QueryExecModeSimpleProtocol},
	} {
		t.Run("query_exec_mode/"+tc.name, func(t *testing.T) {
			subCtx, subStop := context.WithTimeout(t.Context(), 15*time.Second)
			defer subStop()
			cfg, err := pgx.ParseConfig(pg.DSN("calcreplay_app"))
			check(t, err)
			cfg.DefaultQueryExecMode = tc.mode
			conn, err := pgx.ConnectConfig(subCtx, cfg)
			check(t, err)
			defer func() {
				cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(subCtx), 5*time.Second)
				defer cleanCancel()
				_ = conn.Close(cleanCtx)
			}()

			modeScope := idempotency.Scope{TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Operation: "reserve", Key: uuid.New().String()}
			want := idempotency.Receipt{
				ComparisonVersion: 2, Intent: jsontext.Value(`{"quantity":7}`),
				ResponseVersion: 3, HTTPStatus: 201, Response: jsontext.Value(`{"status":"accepted"}`),
			}
			var saved idempotency.Receipt
			var inserted bool
			var acceptedAt time.Time
			check(t, pgx.BeginFunc(subCtx, conn, func(tx pgx.Tx) error {
				var err error
				saved, inserted, acceptedAt, err = idempotency.SaveTx(subCtx, tx, modeScope, want)
				return err
			}))
			if !inserted || saved.HTTPStatus != 201 {
				t.Fatalf("SaveTx got inserted=%t receipt=%+v", inserted, saved)
			}
			assertSQL(t, subCtx, observer, "SELECT accepted_at=$1 FROM app.request_receipt WHERE idempotency_key=$2", acceptedAt, modeScope.Key)
			expectAccepted := func(r idempotency.Receipt) {
				t.Helper()
				original, err := format.DecodeIntent(r)
				check(t, err)
				var resp struct {
					Status string `json:"status"`
				}
				check(t, json.Unmarshal(r.Response, &resp))
				if original.Quantity != 7 || r.ResponseVersion != 3 || r.HTTPStatus != 201 || resp.Status != "accepted" {
					t.Fatalf("receipt returned %+v (status=%q)", r, resp.Status)
				}
			}
			found, err := idempotency.Lookup(subCtx, conn, modeScope)
			check(t, err)
			expectAccepted(found)

			attempt := want
			attempt.Response = jsontext.Value(`{"status":"other"}`)
			var replayed idempotency.Receipt
			check(t, pgx.BeginFunc(subCtx, conn, func(tx pgx.Tx) error {
				var err error
				replayed, inserted, acceptedAt, err = idempotency.SaveTx(subCtx, tx, modeScope, attempt)
				return err
			}))
			if inserted || !acceptedAt.IsZero() {
				t.Fatalf("duplicate SaveTx got inserted=%t acceptedAt=%v", inserted, acceptedAt)
			}
			expectAccepted(replayed)
		})
	}
}

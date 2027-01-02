//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v4"
	"golang.org/x/mod/modfile"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
)

const bookingProductApp = "services/booking"

func TestBookingAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	copyBookingBase(t, root, dir)
	bookingMove := pathRewrite{old: "example.com/backend/tests/integration/booking", new: "example.org/acme/" + bookingProductApp}
	rewriteProduct(t, dir, bookingMove)
	serviceDir := filepath.Join(dir, bookingProductApp)
	regenerateOpenAPI(t, root, serviceDir)
	regenerateOpenAPI(t, root, filepath.Join(serviceDir, "internal", "ownerapi"))
	assertNoTemplateReferences(t, dir)

	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail")
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./" + bookingProductApp + "/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestCountHandlerFailsClosed"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestCountHandlerFailsClosed/canceled-request"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestCountHandlerFailsClosed/canceled-child"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestNewProtectedAPIFailsClosedOnInvalidInputs"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/internal/app", Test: "TestConfigValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/internal/app", Test: "TestLoadConfig"},
	)

	const cursorPkg = "example.org/acme/internal/platform/pagination/cursor"
	sharedDeps := adoptiontest.Paths(strings.Fields(run(t, serviceDir, "go", "list", "-mod=readonly", "-deps", "./internal/handler", "./internal/svc")))
	rejectPathOrSubtree(t, sharedDeps, cursorPkg)
	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "booking-api-base",
			pkg:        "./" + bookingProductApp + "/cmd/api",
			forbidMods: []string{"github.com/riverqueue/", "github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"example.org/acme/internal/platform/identity/browser", "example.org/acme/internal/platform/rpc/delegation"},
		},
		{
			name:       "booking-migrate-base",
			pkg:        "./" + bookingProductApp + "/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3"},
			forbidMods: []string{"github.com/riverqueue/", "golang.org/x/oauth2"},
			forbidPkgs: []string{cursorPkg},
		},
	})
	baseAPI := filepath.Join(bin, "booking-api-base")
	baseMigrate := filepath.Join(bin, "booking-migrate-base")

	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "booking", "app")
	migCfg := cluster.Config("booking_migrator")
	appCfg := cluster.Config("booking_app")

	assertMigrationPlan(t, serviceDir, baseMigrate, []string{"app"}, false)
	runAdoptedMigrate(t, baseMigrate, serviceDir, migCfg, "applied=2")
	runAdoptedMigrate(t, baseMigrate, serviceDir, migCfg, "applied=0")

	baseCtx, baseCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer baseCancel()
	admin := adoptionAdmin(t, cluster, "booking")

	provider := identitytest.New(t, "booking-web", "booking-api", "booking.read booking.write")
	_, err = admin.Exec(baseCtx, `WITH staff AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee'), ($1, 'colleague') RETURNING account_id, subject
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', CASE WHEN subject='employee' THEN ARRAY['R1','R2','R3','R4','R5']
			ELSE ARRAY['R1','R2','R3','R4'] END, '{}'::text[] FROM staff`, provider.Issuer)
	check(t, err)

	tlsDir := t.TempDir()
	apiCA := probe.IssueTLS(t, tlsDir, "booking_api")
	issuerCAFile := filepath.Join(tlsDir, "issuer.crt")
	write(t, issuerCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}))

	apiRoots := x509.NewCertPool()
	if !apiRoots.AppendCertsFromPEM(apiCA) {
		t.Fatal("invalid booking API test CA")
	}
	client := &http.Client{
		Timeout:   4 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: apiRoots}},
	}
	t.Cleanup(client.CloseIdleConnections)

	apiAddr := freeLoopbackAddr(t)
	apiCfgFile := filepath.Join(tlsDir, "booking.yaml")
	rpcCfgFile := filepath.Join(tlsDir, "booking-rpc.yaml")
	writeBookingConfigs(t, apiCfgFile, rpcCfgFile, apiAddr, filepath.Join(tlsDir, "booking_api"), issuerCAFile, provider.Issuer, appCfg)

	invalidCLI, stopCLI := context.WithTimeout(baseCtx, 5*time.Second)
	defer stopCLI()
	cmd := exec.CommandContext(invalidCLI, baseAPI, "-f", apiCfgFile, "-f", apiCfgFile)
	cmd.Env = cleanPGEnv(os.Environ())
	if out, err := cmd.CombinedOutput(); err == nil || strings.TrimSpace(string(out)) != "booking phase=startup outcome=failed cause=configuration_invalid component=config field=-f reason=conflict" {
		t.Fatalf("duplicate booking configuration flags did not produce a safe startup rejection: %v", err)
	}

	access := func(subject string) string {
		return provider.SignAccess(t, map[string]any{"sub": subject, "scope": "booking.read booking.write"})
	}
	token := access("employee")
	baseForbidden := []string{probe.Marker, token}
	baseProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		readyURL:  "https://" + apiAddr,
		client:    client,
		forbidden: baseForbidden,
	}, baseAPI, "-f", apiCfgFile)
	keyR1 := uuid.New().String()
	reserveR1 := func() string {
		req := bookingRequest(t, baseCtx, "https://"+apiAddr, token, keyR1, "R1")
		return createdBookingID(t, probe.SendWith(client, req, 4096))
	}
	idR1 := reserveR1()
	if replayR1 := reserveR1(); replayR1 != idR1 {
		t.Fatalf("base booking replay returned %q, want %q", replayR1, idR1)
	}
	keyR5 := uuid.New().String()
	idR5 := createdBookingID(t, probe.SendWith(client, bookingRequest(t, baseCtx, "https://"+apiAddr, token, keyR5, "R5"), 4096))
	baseForbidden = append(baseForbidden, keyR1, idR1, keyR5, idR5)

	rootGoMod := filepath.Join(root, "go.mod")
	riverVer := requiredModuleVersion(t, rootGoMod, "github.com/riverqueue/river")
	riverDriverVer := requiredModuleVersion(t, rootGoMod, "github.com/riverqueue/river/riverdriver/riverpgxv5")
	resendVer := requiredModuleVersion(t, rootGoMod, "github.com/resend/resend-go/v4")
	smtpVer := requiredModuleVersion(t, rootGoMod, "github.com/wneessen/go-mail")
	const otelGRPC = "go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	const productExclusion = "github.com/riverqueue/river@v0.0.1"
	run(t, dir, "go", "mod", "edit", "-exclude="+productExclusion)
	copyBookingJobs(t, root, dir)
	rewriteProduct(t, dir, bookingMove)
	regenerateProto(t, filepath.Join(serviceDir, "rpc"), "api/proto", "gen")
	workerMain := filepath.Join(dir, bookingProductApp, "jobs", "cmd", "worker", "main.go")
	write(t, workerMain, bytes.ReplaceAll(read(t, workerMain),
		[]byte("tests/integration/booking/jobs/cmd/worker/worker.yaml"),
		[]byte(bookingProductApp+"/jobs/cmd/worker/worker.yaml")))
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "get",
		"github.com/riverqueue/river@"+riverVer,
		"github.com/riverqueue/river/riverdriver/riverpgxv5@"+riverDriverVer,
		"github.com/resend/resend-go/v4@"+resendVer,
		"github.com/wneessen/go-mail@"+smtpVer,
		otelGRPC+"@"+requiredModuleVersion(t, rootGoMod, otelGRPC),
	)
	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")
	jobsMod := adoptiontest.Product(t, dir)
	if !slices.ContainsFunc(jobsMod.Exclude, func(ex *modfile.Exclude) bool {
		return ex.Mod.String() == productExclusion
	}) {
		t.Fatal("adding Jobs removed the product's module exclusion")
	}

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./" + bookingProductApp + "/jobs/...", "./" + bookingProductApp + "/rpc/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/jobs/prepare", Test: "TestSourceAccessPreservesFailures"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/rpc", Test: "TestBookingRPCValidation"},
	)

	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "booking-rpc-jobs",
			pkg:        "./" + bookingProductApp + "/cmd/rpc",
			reqMods:    []string{"github.com/riverqueue/river", "google.golang.org/grpc"},
			forbidPkgs: []string{cursorPkg},
		},
		{
			name:       "booking-api-jobs",
			pkg:        "./" + bookingProductApp + "/jobs/cmd/api",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/identity/browser",
				"example.org/acme/internal/platform/mail/resend",
				"example.org/acme/internal/platform/mail/smtp",
				"example.org/acme/internal/platform/mail/mailworker",
				"example.org/acme/internal/platform/mail/mailtemplate",
			},
		},
		{
			name:       "booking-migrate-jobs",
			pkg:        "./" + bookingProductApp + "/jobs/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail", "golang.org/x/oauth2"},
			forbidPkgs: []string{cursorPkg},
		},
		{
			name:            "booking-worker",
			pkg:             "./" + bookingProductApp + "/jobs/cmd/worker",
			reqMods:         []string{"github.com/riverqueue/river", "github.com/resend/resend-go/v4"},
			forbidMods:      []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "github.com/wneessen/go-mail"},
			forbidPkgs:      []string{cursorPkg},
			forbidExactPkgs: []string{"example.org/acme/internal/platform/web"},
		},
	})
	jobsAPI := filepath.Join(bin, "booking-api-jobs")
	jobsMigrate := filepath.Join(bin, "booking-migrate-jobs")
	jobsWorker := filepath.Join(bin, "booking-worker")

	provider.Advance(time.Since(provider.Now()))
	token = access("employee")
	type reservation struct {
		ID   string `json:"id"`
		Room string `json:"room"`
	}
	first, last := reservation{idR1, "R1"}, reservation{idR5, "R5"}
	if last.ID < first.ID {
		first, last = last, first
	}
	get := func(path string, headers http.Header, dst any) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+apiAddr+"/v1/reservations"+path, http.NoBody)
		check(t, err)
		req.Header = headers
		req.Header.Set("Authorization", "Bearer "+token)
		resp := probe.SendWith(client, req, 4096)
		check(t, resp.Err)
		if resp.Status != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" || resp.Media != "application/json" {
			t.Fatalf("reservation read returned %d, want 200 JSON with no-store", resp.Status)
		}
		if json.Unmarshal(resp.Body, dst, json.RejectUnknownMembers(true)) != nil {
			t.Fatal("invalid reservation response")
		}
	}
	type page struct {
		Items []reservation  `json:"items"`
		Next  jsontext.Value `json:"next_page_token"`
	}
	var start page
	get("", http.Header{"Page-Size": {"1"}}, &start)
	var next string
	if !slices.Equal(start.Items, []reservation{first}) || json.Unmarshal(start.Next, &next) != nil || next == "" {
		t.Fatal("base API did not return the lower reservation and a continuation")
	}
	var card reservation
	get("/"+first.ID, http.Header{}, &card)
	if card != first {
		t.Fatal("base reservation card did not match the first page")
	}
	stopHostProc(t, baseProc, "base-api", append(baseForbidden, token, next)...)

	jobsCtx, jobsCancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer jobsCancel()

	workerPass := string(probe.Password())
	workerPassFile := filepath.Join(tlsDir, "booking_worker_password")
	write(t, workerPassFile, []byte(workerPass))
	_, err = admin.Exec(jobsCtx, fmt.Sprintf(`CREATE ROLE booking_worker LOGIN PASSWORD '%s';
		GRANT CONNECT ON DATABASE booking TO booking_worker;
		GRANT USAGE ON SCHEMA app TO booking_worker;
		ALTER ROLE booking_worker IN DATABASE booking SET search_path = app, pg_temp;`, workerPass))
	check(t, err)

	assertMigrationPlan(t, serviceDir, jobsMigrate, []string{"app", "worker"}, true)
	runAdoptedMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=4")
	runAdoptedMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=0")

	_, err = admin.Exec(jobsCtx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT account_id, subject || '@example.test' FROM app.customers`)
	check(t, err)

	otherToken := access("colleague")
	keyR2 := uuid.New().String()
	jobsForbidden := []string{probe.Marker, token, otherToken, next, idR1, idR5, keyR2, "employee@example.test", "colleague@example.test"}
	jobsProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		readyURL:  "https://" + apiAddr,
		client:    client,
		forbidden: jobsForbidden,
	}, jobsAPI, "-f", apiCfgFile)
	var resumed, restarted page
	get("", http.Header{"Page-Size": {"1"}, "Page-Token": {next}}, &resumed)
	if !slices.Equal(resumed.Items, []reservation{last}) || resumed.Next != nil {
		t.Fatal("jobs API did not resume at the higher reservation and finish the list")
	}
	get("", http.Header{"Page-Size": {"2"}}, &restarted)
	if !slices.Equal(restarted.Items, []reservation{first, last}) || restarted.Next != nil {
		t.Fatal("jobs API did not return both base reservations in ascending order")
	}
	var expected []bookingConfirmation
	t.Run("RoomContention", func(t *testing.T) {
		first, second := contendForRoom(t, admin, client,
			bookingRequest(t, jobsCtx, "https://"+apiAddr, token, keyR2, "R2"),
			bookingRequest(t, jobsCtx, "https://"+apiAddr, otherToken, keyR2, "R2"))
		recipient := "employee@example.test"
		if second.Status == http.StatusCreated {
			first, second = second, first
			recipient = "colleague@example.test"
		}
		idR2 := createdBookingID(t, first)
		check(t, second.Err)
		var problem struct {
			Code string `json:"code"`
		}
		check(t, json.Unmarshal(second.Body, &problem))
		if second.Status != http.StatusConflict || problem.Code != "conflict" {
			t.Fatalf("losing reservation returned %d %s, want 409 conflict", second.Status, second.Body)
		}
		winner := queuedBooking(t, admin, idR2, "R2", recipient, 1)
		expected = append(expected, winner)
		jobsForbidden = append(jobsForbidden, idR2)
	})

	delegated := provider.SignAccess(t, map[string]any{
		"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
		"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
	})
	rpcProc, conn := startBookingRPC(t, filepath.Join(bin, "booking-rpc-jobs"), rpcCfgFile)
	rpc := bookingv1.NewBookingServiceClient(conn)
	t.Run("WriteAdmission", func(t *testing.T) {
		ctx := metadata.NewOutgoingContext(jobsCtx, metadata.Pairs("authorization", "Bearer "+delegated))
		request := &bookingv1.CreateReservationRequest{RequestKey: new(uuid.New().String()), Room: new("R3")}
		short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		var trailer metadata.MD
		_, err := rpc.CreateReservation(short, request, grpc.Trailer(&trailer))
		if status.Code(err) != codes.DeadlineExceeded || !peer.Uncommitted(trailer) {
			t.Fatalf("short deadline returned %v, want uncommitted rejection", err)
		}
		for _, grant := range []string{"INSERT ON app.reservations", "INSERT (send_by) ON app.mail_deliveries"} {
			_, err = admin.Exec(ctx, "REVOKE "+grant+" FROM booking_app")
			check(t, err)
			ready, err := health.NewHealthClient(conn).Check(jobsCtx, &health.HealthCheckRequest{})
			check(t, err)
			if ready.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
				t.Fatalf("ready without %s", grant)
			}
			_, err = rpc.CreateReservation(ctx, request)
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("without %s: %v", grant, err)
			}
			var untouched bool
			check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.reservations WHERE request_key=$1)
				AND (SELECT count(*)=$2 FROM app.mail_deliveries) AND (SELECT count(*)=$2 FROM app.river_job)`, request.GetRequestKey(), len(expected)).Scan(&untouched))
			if !untouched {
				t.Fatalf("partial write without %s", grant)
			}
			_, err = admin.Exec(ctx, "GRANT "+grant+" TO booking_app")
			check(t, err)
			if !rpcclient.Ready(jobsCtx, conn) {
				t.Fatalf("unready after restoring %s", grant)
			}
		}
	})
	httpReserve := func(t *testing.T, key, room string) string {
		t.Helper()
		req := bookingRequest(t, jobsCtx, "https://"+apiAddr, token, key, room)
		return createdBookingID(t, probe.SendWith(client, req, 4096))
	}
	rpcReserve := func(t *testing.T, key, room string) string {
		t.Helper()
		ctx := metadata.NewOutgoingContext(jobsCtx, metadata.Pairs("authorization", "Bearer "+delegated))
		result, err := rpc.CreateReservation(ctx, &bookingv1.CreateReservationRequest{RequestKey: &key, Room: &room})
		check(t, err)
		return result.GetId()
	}
	jobsForbidden = append(jobsForbidden, delegated)
	for _, tc := range []struct {
		name, room     string
		create, replay func(*testing.T, string, string) string
	}{
		{"HTTPThenRPC", "R3", httpReserve, rpcReserve},
		{"RPCThenHTTP", "R4", rpcReserve, httpReserve},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := uuid.New().String()
			id := tc.create(t, key, tc.room)
			want := queuedBooking(t, admin, id, tc.room, "employee@example.test", len(expected)+1)
			expected = append(expected, want)
			jobsForbidden = append(jobsForbidden, key, id)
			if got := tc.replay(t, key, tc.room); got != id {
				t.Fatalf("replayed reservation %q, want %q", got, id)
			}
			if got := queuedBooking(t, admin, id, tc.room, want.recipient, len(expected)); got != want {
				t.Fatalf("replay changed confirmation from %+v to %+v", want, got)
			}
		})
	}
	stopHostProc(t, rpcProc, "jobs-rpc", jobsForbidden...)
	jobsLogs := stopHostProc(t, jobsProc, "jobs-api", jobsForbidden...)
	assertShutdownPhases(t, jobsLogs, "booking", standardShutdownPhases...)
	pgtest.AwaitSQL(t, admin, 2*time.Second, 20*time.Millisecond, "SELECT count(*) = 0 FROM pg_stat_activity WHERE usename = 'booking_app'")
	if t.Failed() || len(expected) == 0 {
		return
	}

	workerCtx, workerCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer workerCancel()

	mailSrv := startAdoptedResendStub(t)
	workerCfgFile := filepath.Join(tlsDir, "worker.yaml")
	workerCfg, err := yaml.Marshal(struct {
		Postgres postgres.Config `yaml:"Postgres"`
		Mail     resend.Config   `yaml:"Mail"`
	}{
		Postgres: postgres.Config{
			Address:      appCfg.Address,
			Database:     "booking",
			User:         "booking_worker",
			PasswordFile: workerPassFile,
			CAFile:       appCfg.CAFile,
			MaxConns:     8,
		},
		Mail: mailSrv.config("Booking <no-reply@example.test>"),
	})
	check(t, err)
	write(t, workerCfgFile, workerCfg)

	workerForbidden := []string{probe.Marker, workerPass, mailSrv.apiKey, "employee@example.test", "colleague@example.test"}
	workerProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		forbidden: workerForbidden,
	}, jobsWorker, "-f", workerCfgFile)
	pollCtx, pollCancel := context.WithTimeout(workerCtx, 20*time.Second)
	defer pollCancel()
	pending := errors.New("delivery not yet completed")
	_, err = backoff.Retry(pollCtx, func() (bool, error) {
		select {
		case <-workerProc.Done():
			return false, backoff.Permanent(errors.New("booking worker exited before completing delivery"))
		default:
		}
		var ok bool
		err := admin.QueryRow(pollCtx, `SELECT count(*)=$1
			FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
			WHERE d.status='sent' AND d.provider_name='resend' AND d.provider_message_id='adopt-booking-' || d.delivery_id::text
			AND d.finalized_at IS NOT NULL AND j.state='completed'`, len(expected)).Scan(&ok)
		if err == nil && !ok {
			return false, pending
		}
		return ok, err
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		workerLogs := workerProc.Output()
		assertLogsRedacted(t, workerLogs, workerForbidden...)
		t.Fatalf("booking worker did not complete delivery: err=%v out=%s", err, workerLogs)
	}
	stopHostProc(t, workerProc, "jobs-worker", workerForbidden...)
	pgtest.AwaitSQL(t, admin, 2*time.Second, 20*time.Millisecond, "SELECT count(*) = 0 FROM pg_stat_activity WHERE usename = 'booking_worker'")

	for _, want := range expected {
		stored, found, count := mailSrv.byKey(want.deliveryID)
		if !found || count != len(expected) || stored.calls != 1 || len(stored.To) != 1 || stored.To[0] != want.recipient ||
			stored.Subject != "Booking confirmed: west / "+want.room || !strings.Contains(stored.Text, want.id) {
			t.Fatalf("unexpected booking email for %s: found=%v count=%d stored=%+v", want.room, found, count, stored)
		}
	}
}

type bookingConfirmation struct {
	id, room, recipient, deliveryID string
	jobID                           int64
}

func queuedBooking(t *testing.T, admin *pgx.Conn, id, room, recipient string, total int) bookingConfirmation {
	t.Helper()
	want := bookingConfirmation{id: id, room: room, recipient: recipient}
	var single bool
	check(t, admin.QueryRow(t.Context(), `SELECT d.delivery_id::text, j.id,
		(SELECT count(*) FROM app.reservations)=$3+2
		AND (SELECT count(*) FROM app.mail_deliveries)=$3
		AND (SELECT count(*) FROM app.river_job)=$3
		FROM app.reservations r JOIN app.mail_deliveries d ON d.source_id=r.reservation_id
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE r.reservation_id=$1 AND r.office='west' AND r.room=$2`, id, room, total).Scan(&want.deliveryID, &want.jobID, &single))
	if !single {
		t.Fatalf("expected one reservation for %s and %d total deliveries and jobs", room, total)
	}
	return want
}

func startBookingRPC(t *testing.T, binary, configFile string) (*probe.Process, *grpc.ClientConn) {
	t.Helper()
	dir := filepath.Dir(configFile)
	check(t, mtls.Write(dir, "portal.test"))
	addr := freeLoopbackAddr(t)
	proc := startHostProc(t, hostProcConfig{env: cleanPGEnv(os.Environ())}, binary, configFile, addr)
	conn, err := rpcclient.ConnectWorkerTLS("booking", 4096,
		rpcclient.Target{Target: addr, TimeoutMillis: 5000},
		peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, "portal.test.pem"), KeyFile: filepath.Join(dir, "portal.test.key")},
		"server.test",
	)
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || ready.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("booking RPC is not ready: status=%s err=%v\n%s", ready.GetStatus(), err, proc.Output())
	}
	return proc, conn
}

type adoptedResendPayload struct {
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text"`
	calls   int
}

type adoptedResendStub struct {
	server  *httptest.Server
	apiKey  string
	keyFile string
	caFile  string

	mu       sync.Mutex
	accepted map[string]adoptedResendPayload
}

func startAdoptedResendStub(t *testing.T) *adoptedResendStub {
	t.Helper()
	s := &adoptedResendStub{
		apiKey:   string(probe.Password()),
		accepted: map[string]adoptedResendPayload{},
	}
	s.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+s.apiKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var payload adoptedResendPayload
		if err := json.UnmarshalRead(r.Body, &payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		if accepted, exists := s.accepted[key]; exists {
			payload = accepted
		}
		payload.calls++
		s.accepted[key] = payload
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"adopt-booking-%s"}`, key)
	}))
	t.Cleanup(s.server.Close)
	dir := t.TempDir()
	s.keyFile = filepath.Join(dir, "resend_api_key")
	s.caFile = filepath.Join(dir, "resend_ca.pem")
	write(t, s.keyFile, []byte(s.apiKey+"\n"))
	write(t, s.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.server.Certificate().Raw}))
	return s
}

func (s *adoptedResendStub) config(from string) resend.Config {
	return resend.Config{
		BaseURL:              s.server.URL,
		APIKeyFile:           s.keyFile,
		CAFile:               s.caFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
	}
}

func (s *adoptedResendStub) byKey(key string) (adoptedResendPayload, bool, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.accepted[key]
	return p, ok, len(s.accepted)
}

func copyBookingBase(t *testing.T, root, dir string) {
	t.Helper()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql", "dev/generate/bearer.tmpl"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{
		"internal/bearerassembly", "internal/httpassembly", "internal/pgrun", "internal/trustassembly",
		"internal/drain", "internal/httpscheck", "internal/tablecheck", "internal/runtimemetrics", "rpc/peer",
		"pagination", "idempotency", "service", "postgres",
		"proc", "telemetry",
	} {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", pkg), filepath.Join(dir, "internal", "platform", pkg), map[string]bool{"testdata": true})
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", "web"), filepath.Join(dir, "internal", "platform", "web"), map[string]bool{"browserapi": true, "testdata": true})
	copyBearerSources(t, root, dir)
	dst := filepath.Join(dir, bookingProductApp)
	src := filepath.Join(root, "tests", "integration", "booking")
	for _, file := range []string{"booking.go", "booking_unit_test.go"} {
		write(t, filepath.Join(dst, file), read(t, filepath.Join(src, file)))
	}
	for _, sub := range []string{"api", "cmd", "schema", "internal/access", "internal/app", "internal/handler", "internal/ownerapi", "internal/pages", "internal/svc"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
}

func copyBookingJobs(t *testing.T, root, dir string) {
	t.Helper()
	for _, pkg := range []string{"jobs", "worker", "rpc/peerclient", "rpc/pgrpc", "rpc/delegation", "rpc/delegatedrpc", "rpc/pgpeer", "rpc/peerapi"} {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", pkg), filepath.Join(dir, "internal", "platform", pkg), map[string]bool{"testdata": true})
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform", "mail"), filepath.Join(dir, "internal", "platform", "mail"), map[string]bool{"resenddelivery": true, "testdata": true})
	for _, pkg := range []string{"jobs", "rpc"} {
		check(t, os.CopyFS(filepath.Join(dir, bookingProductApp, pkg), os.DirFS(filepath.Join(root, "tests", "integration", "booking", pkg))))
	}
	write(t, filepath.Join(dir, bookingProductApp, "cmd", "rpc", "main.go"), read(t, "testdata/bookingrpc/main.go"))
}

func runAdoptedMigrate(t *testing.T, binary, workdir string, cfg postgres.Config, expect string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = workdir
	cmd.Env = append(cleanPGEnv(os.Environ()),
		"DATA_ADDRESS="+cfg.Address,
		"DATA_PASSWORD_FILE="+cfg.PasswordFile,
		"DATA_CA_FILE="+cfg.CAFile,
	)
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	assertLogsRedacted(t, got, string(read(t, cfg.PasswordFile)))
	wantErr := !strings.HasPrefix(expect, "applied=")
	if (err != nil) != wantErr || got != expect {
		t.Fatalf("%s got %q (err=%v), want %q", filepath.Base(binary), got, err, expect)
	}
}

func cleanPGEnv(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

type bookingTLSConfig struct {
	CertFile string `yaml:"CertFile"`
	KeyFile  string `yaml:"KeyFile"`
}

type bookingIdentityConfig struct {
	Issuer   string `yaml:"Issuer"`
	CAFile   string `yaml:"CAFile"`
	ClientID string `yaml:"ClientID"`
	Audience string `yaml:"Audience"`
}

type bookingAPIConfig struct {
	CursorKeyFiles     []string              `yaml:"CursorKeyFiles,omitempty"`
	ListenOn           string                `yaml:"ListenOn"`
	TimeoutMillis      int64                 `yaml:"TimeoutMillis"`
	ShutdownWaitMillis int64                 `yaml:"ShutdownWaitMillis"`
	MaxBytes           int64                 `yaml:"MaxBytes"`
	MaxConcurrent      int                   `yaml:"MaxConcurrent"`
	TLS                bookingTLSConfig      `yaml:"TLS"`
	Identity           bookingIdentityConfig `yaml:"Identity"`
	Postgres           postgres.Config       `yaml:"Postgres"`
}

func writeBookingConfigs(t *testing.T, apiPath, rpcPath, listenOn, certDir, issuerCA, issuerURL string, pg postgres.Config) {
	t.Helper()
	pg.MaxConns = 4
	cfg := bookingAPIConfig{
		ListenOn:           listenOn,
		TimeoutMillis:      2000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      8,
		TLS: bookingTLSConfig{
			CertFile: certDir + "/server.crt",
			KeyFile:  certDir + "/server.key",
		},
		Identity: bookingIdentityConfig{
			Issuer:   issuerURL,
			CAFile:   issuerCA,
			ClientID: "booking-web",
			Audience: "booking-api",
		},
		Postgres: pg,
	}
	raw, err := yaml.Marshal(cfg)
	check(t, err)
	write(t, rpcPath, raw)
	key := make([]byte, 32)
	_, err = rand.Read(key)
	check(t, err)
	keyPath := filepath.Join(filepath.Dir(apiPath), "cursor.key")
	write(t, keyPath, key)
	cfg.CursorKeyFiles = []string{keyPath}
	raw, err = yaml.Marshal(cfg)
	check(t, err)
	write(t, apiPath, raw)
}

func bookingRequest(t *testing.T, ctx context.Context, baseURL, token, key, room string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/reservations", strings.NewReader(fmt.Sprintf(`{"room":%q}`, room)))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	return req
}

func contendForRoom(t *testing.T, admin *pgx.Conn, client *http.Client, a, b *http.Request) (probe.HTTPResult, probe.HTTPResult) {
	t.Helper()
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.reservations IN SHARE MODE")
	check(t, err)
	var first, second probe.HTTPResult
	wg.Go(func() { first = probe.SendWith(client, a, 4096) })
	wg.Go(func() { second = probe.SendWith(client, b, 4096) })
	pgtest.AwaitSQL(t, admin, 3*time.Second, 5*time.Millisecond, `SELECT count(*)=2 FROM pg_locks
		WHERE relation='app.reservations'::regclass AND mode='RowExclusiveLock' AND NOT granted`)
	check(t, tx.Commit(ctx))
	wg.Wait()
	return first, second
}

func createdBookingID(t *testing.T, resp probe.HTTPResult) string {
	t.Helper()
	check(t, resp.Err)
	if resp.Status != http.StatusCreated {
		t.Fatalf("POST /v1/reservations = %d body=%s, want 201", resp.Status, resp.Body)
	}
	var out struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(resp.Body, &out))
	if out.ID == "" || resp.Header.Get("Location") != "/v1/reservations/"+out.ID {
		t.Fatalf("unexpected created response body=%s location=%q", resp.Body, resp.Header.Get("Location"))
	}
	return out.ID
}

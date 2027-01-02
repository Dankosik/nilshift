package delegation_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type exchangeProvider struct {
	*bearertest.Issuer
}

func newExchangeProvider(t *testing.T) *exchangeProvider {
	t.Helper()
	return &exchangeProvider{Issuer: bearertest.NewIssuer(t)}
}

func (p *exchangeProvider) trust(t *testing.T) *identity.Trust {
	t.Helper()
	return p.Trust(t, func(c *identity.Config) {
		c.MaxBytes = 8192
	})
}

func newTestExchanger(t *testing.T, trust *identity.Trust, timeout time.Duration) *delegation.Exchanger {
	t.Helper()
	ex, err := delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: timeout, MaxBytes: 4096,
		Name: "invitations", Audience: "invitations-rpc",
	})
	if err != nil {
		t.Fatal(err)
	}
	return ex
}

func (p *exchangeProvider) signSubject(t *testing.T, scope string, ttl int64) string {
	t.Helper()
	now := p.Clock.Load()
	return p.Sign(t, map[string]any{
		"iss": p.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "sid": "private-sid", "jti": "subj-jti", "scope": scope,
		"iat": now - 5, "exp": now + ttl,
	})
}

func (p *exchangeProvider) signExchanged(t *testing.T, overrides map[string]any) string {
	t.Helper()
	now := p.Clock.Load()
	claims := map[string]any{
		"iss": p.URL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
		"sub": "private-user", "sid": "private-sid", "jti": "exch-jti", "scope": "invitations.get invitations.create",
		"iat": now, "exp": now + 30,
	}
	for k, v := range overrides {
		if v == nil {
			delete(claims, k)
		} else {
			claims[k] = v
		}
	}
	return p.Sign(t, claims)
}

func (*exchangeProvider) authenticatedContext(t *testing.T, trust *identity.Trust, raw string) context.Context {
	t.Helper()
	return bearertest.AuthenticatedContext(t, trust, identity.Profile{ClientID: "frontend-web", Audience: "portal-api"}, "invitations.get", raw)
}

func TestExchangerConfigurationAndZeroValue(t *testing.T) {
	future := identity.Access{ExpiresAt: time.Now().Add(time.Hour)}
	if (*delegation.Exchanger)(nil).Name() != "" {
		t.Fatal("nil Exchanger returned non-empty Name")
	}
	if !(*delegation.Exchanger)(nil).Expired(future) {
		t.Fatal("nil Exchanger reported live credentials")
	}
	var zero delegation.Exchanger
	if !zero.Expired(future) {
		t.Fatal("zero Exchanger reported live credentials")
	}
	if _, err := zero.Exchange(t.Context(), "invitations.get"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("zero Exchanger = %v, want ErrUnavailable", err)
	}
	var zeroTok delegation.Credentials
	if !zeroTok.RequireTransportSecurity() {
		t.Fatal("Credentials did not require transport security")
	}
	if _, err := zeroTok.GetRequestMetadata(t.Context()); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("zero Credentials metadata = %v, want ErrInvalid", err)
	}
	p := newExchangeProvider(t)
	trust := p.trust(t)
	validCfg := delegation.ExchangerConfig{ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096, Name: "inv", Audience: "invitations-rpc"}
	if ex, err := delegation.NewExchanger(t.Context(), trust, validCfg); err != nil || ex == nil || ex.Name() != "inv" {
		t.Fatalf("valid exchanger configuration got (%v, %v)", ex, err)
	}
	for _, badName := range []string{"", " inv", "inv ", "inv\nforged", "inv\rforged", "inv\x00", "inv\tbad", "inv\xff"} {
		cfg := validCfg
		cfg.Name = badName
		ex, err := delegation.NewExchanger(t.Context(), trust, cfg)
		detail, ok := configerr.Details(err)
		if ex != nil || !errors.Is(err, identity.ErrConfig) || !ok || detail.Field != "Name" || detail.Reason != string(configerr.Invalid) {
			t.Fatalf("invalid name %q got (%v, %v, detail=%+v), want Name invalid", badName, ex, err, detail)
		}
	}
	for _, tc := range []struct {
		trust *identity.Trust
		cfg   delegation.ExchangerConfig
	}{
		{nil, validCfg},
		{&identity.Trust{}, validCfg},
		{trust, delegation.ExchangerConfig{ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: "inv", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: "inv", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: " ", Timeout: time.Second, MaxBytes: 4096, Name: "inv", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: 0, MaxBytes: 4096, Name: "inv", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: time.Second, MaxBytes: 0, Name: "inv", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: " ", Audience: "invitations-rpc"}},
		{trust, delegation.ExchangerConfig{ClientID: "portal", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: "inv"}},
	} {
		want := error(identity.ErrConfig)
		if tc.trust == nil || tc.trust.Issuer() == "" {
			want = configerr.ErrAssembly
		}
		if ex, err := delegation.NewExchanger(t.Context(), tc.trust, tc.cfg); ex != nil || !errors.Is(err, want) {
			t.Fatalf("invalid exchanger configuration got (%v, %v), want %v", ex, err, want)
		}
	}
}

func TestExchangerSuccessLocalGuardsAndRedaction(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	const clientID = "portal:api"
	const secret = "private-secret+1/2=3"
	const escapedSecret = "private-secret%2B1%2F2%3D3"
	cfg := delegation.ExchangerConfig{
		ClientID: clientID, ClientSecret: secret, Timeout: time.Second, MaxBytes: 8192,
		Name: "invitations", Audience: "invitations-rpc",
	}
	ex, err := delegation.NewExchanger(t.Context(), trust, cfg)
	if err != nil {
		t.Fatal(err)
	}

	recorder := oteltest.RecordSpans(t)
	logs := oteltest.CaptureLogs(t)

	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 120)
	ctx := p.authenticatedContext(t, trust, subjectRaw)
	exchangedRaw := p.signExchanged(t, map[string]any{"client_id": clientID, "azp": clientID})

	p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "portal%3Aapi" || pass != escapedSecret {
			t.Error("expected form-escaped client ID and secret in Basic authentication")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" ||
			r.PostForm.Get("subject_token") != subjectRaw ||
			r.PostForm.Get("subject_token_type") != "urn:ietf:params:oauth:token-type:access_token" ||
			r.PostForm.Get("requested_token_type") != "urn:ietf:params:oauth:token-type:access_token" ||
			r.PostForm.Get("audience") != "invitations-rpc" ||
			r.PostForm.Get("scope") != "invitations.create invitations.get" {
			t.Error("unexpected exchange form")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.MarshalWrite(w, map[string]any{
			"access_token":      exchangedRaw,
			"token_type":        "Bearer",
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
			"expires_in":        30,
		})
	})

	spanCtx, span := otel.Tracer("test").Start(ctx, "exchange")
	tok, err := ex.Exchange(spanCtx, "invitations.create", "invitations.get", "invitations.create")
	span.End()
	if err != nil {
		t.Fatalf("Exchange failed: %v", err)
	}
	if tok.Access.Subject != "private-user" || tok.Access.ClientID != clientID || tok.Access.SID != "private-sid" {
		t.Fatalf("unexpected delegated access: %+v", tok.Access)
	}
	if ex.Expired(tok.Access) || !ex.Expired(identity.Access{ExpiresAt: trust.Now()}) || !ex.Expired(identity.Access{}) {
		t.Fatal("only credentials expiring after the current time should be live")
	}
	md, err := tok.GetRequestMetadata(t.Context())
	if err != nil || md["authorization"] != "Bearer "+exchangedRaw || !tok.RequireTransportSecurity() {
		t.Fatalf("unexpected request metadata or transport security: %v", err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), secret) {
		t.Fatal("ExchangerConfig formatting exposed client secret")
	}
	if formatted := fmt.Sprintf("%v %+v %#v", ex, ex, ex); strings.Contains(formatted, secret) || strings.Contains(formatted, escapedSecret) {
		t.Fatal("Exchanger formatting exposed client secret")
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", tok, tok, tok), exchangedRaw) {
		t.Fatal("Credentials formatting exposed raw token")
	}
	if _, err := json.Marshal(tok); err == nil {
		t.Fatal("Credentials unexpectedly marshaled to JSON")
	}
	var nilEx *delegation.Exchanger
	slog.Info("exchanger_check",
		slog.Any("ex", ex),
		slog.Any("nil_ex", nilEx),
		slog.Any("cfg", cfg),
		slog.Any("targets", []delegation.ExchangerConfig{cfg}),
		slog.Any("delegated", tok),
	)
	if !strings.Contains(logs.String(), `"ex":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"nil_ex":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"cfg":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"delegated":"[redacted]"`) {
		t.Fatalf("missing slog redaction on exchange types: %s", logs.String())
	}
	if !strings.Contains(logs.String(), `"outcome":"accepted"`) || !strings.Contains(logs.String(), `"target":"invitations"`) {
		t.Fatalf("missing accepted exchange log: %s", logs.String())
	}
	spans := recorder.Ended()
	if len(spans) == 0 || spans[len(spans)-1].Name() != "exchange" {
		t.Fatal("missing exchange span")
	}
	events := spans[len(spans)-1].Events()
	if len(events) != 1 || events[0].Name != "delegation exchange" ||
		!slices.Contains(events[0].Attributes, attribute.String("target", "invitations")) ||
		!slices.Contains(events[0].Attributes, attribute.String("outcome", "accepted")) {
		t.Fatal("missing successful exchange event with configured target")
	}
	observed := logs.String() + fmt.Sprint(spans)
	for _, sensitive := range []string{secret, escapedSecret, subjectRaw, exchangedRaw, "private-user", "private-sid"} {
		if strings.Contains(observed, sensitive) {
			t.Fatal("sensitive value leaked into telemetry")
		}
	}

	before := p.TokenRequests.Load()
	checkLocalRefusal := func(name string, callCtx context.Context, scopes []string, wantErr error, wantOutcome string) {
		t.Helper()
		logs.Reset()
		if _, err := ex.Exchange(callCtx, scopes...); !errors.Is(err, wantErr) {
			t.Fatalf("%s = %v, want %v", name, err, wantErr)
		}
		if logged := logs.String(); strings.Count(logged, `"msg":"delegation exchange"`) != 1 ||
			!strings.Contains(logged, `"outcome":"`+wantOutcome+`"`) || !strings.Contains(logged, `"target":"invitations"`) {
			t.Fatalf("%s logged %s, want outcome %q", name, logged, wantOutcome)
		}
	}
	checkLocalRefusal("missing subject", t.Context(), []string{"invitations.get"}, delegation.ErrMissingSubject, "missing_caller")
	otherProvider := newExchangeProvider(t)
	otherTrust := otherProvider.trust(t)
	otherSubjCtx := otherProvider.authenticatedContext(t, otherTrust, otherProvider.signSubject(t, "openid invitations.get", 120))
	checkLocalRefusal("wrong-issuer subject", otherSubjCtx, []string{"invitations.get"}, delegation.ErrMissingSubject, "missing_caller")
	sessionlessRaw := p.Sign(t, map[string]any{
		"iss": p.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "private-user", "jti": "no-sid-jti", "scope": "invitations.get",
		"iat": p.Clock.Load() - 5, "exp": p.Clock.Load() + 120,
	})
	sessionlessCtx := p.authenticatedContext(t, trust, sessionlessRaw)
	checkLocalRefusal("sessionless subject", sessionlessCtx, []string{"invitations.get"}, identity.ErrInvalid, "invalid_subject")
	for _, scopes := range [][]string{nil, {"openid"}, {"offline_access"}, {"bad scope"}} {
		checkLocalRefusal(fmt.Sprintf("bad scopes %v", scopes), ctx, scopes, delegation.ErrExchangeDenied, "rejected")
	}
	readOnlyRaw := p.signSubject(t, "openid invitations.get", 120)
	readOnlyCtx := p.authenticatedContext(t, trust, readOnlyRaw)
	checkLocalRefusal("scope widening", readOnlyCtx, []string{"invitations.get", "invitations.create"}, delegation.ErrScopeDenied, "scope_denied")
	p.Clock.Add(120)
	checkLocalRefusal("expired subject", ctx, []string{"invitations.get"}, identity.ErrExpired, "expired_subject")
	if p.TokenRequests.Load() != before {
		t.Fatal("local guard contacted the provider")
	}
}

func TestExchangerRequiresTokenEndpointAtStartup(t *testing.T) {
	p := newExchangeProvider(t)
	p.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, map[string]string{"issuer": p.URL, "jwks_uri": p.JWKSURL})
	})
	trust := p.trust(t)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	ex, err := delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096,
		Name: "invitations", Audience: "invitations-rpc",
	})
	if ex != nil || !errors.Is(err, identity.ErrUnavailable) || p.TokenRequests.Load() != 0 {
		t.Fatalf("exchanger %v, error %v, requests %d", ex, err, p.TokenRequests.Load())
	}
}

func TestExchangerAcceptsMaxInt64ResponseLimit(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex, err := delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "secret", Timeout: time.Second, MaxBytes: math.MaxInt64,
		Name: "invitations", Audience: "invitations-rpc",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := p.authenticatedContext(t, trust, p.signSubject(t, "invitations.get", 60))
	raw := p.signExchanged(t, map[string]any{"scope": "invitations.get"})
	p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.MarshalWrite(w, map[string]string{
			"access_token": raw, "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})
	creds, err := ex.Exchange(ctx, "invitations.get")
	if err != nil {
		t.Fatal(err)
	}
	md, err := creds.GetRequestMetadata(ctx)
	if err != nil || md["authorization"] != "Bearer "+raw {
		t.Fatalf("exchange with MaxInt64 limit lost the delegated credential: %v", err)
	}
}

func TestExchangerDiscardsCredentialsWhenValidationIsCanceled(t *testing.T) {
	t.Run("key_lookup", func(t *testing.T) { testCanceledValidation(t, 1, context.Canceled) })
	t.Run("claim_checks", func(t *testing.T) { testCanceledValidation(t, 2, context.Canceled) })
	t.Run("exchange_deadline", func(t *testing.T) { testCanceledValidation(t, 2, context.DeadlineExceeded) })
}

type pendingCancellation struct {
	context.Context
	deadline time.Time
}

func (c pendingCancellation) Deadline() (time.Time, bool) { return c.deadline, true }

func testCanceledValidation(t *testing.T, interruptAtRead int32, want error) {
	t.Helper()
	const exchangeTimeout = 100 * time.Millisecond
	p := newExchangeProvider(t)
	var interrupt func()
	var responseStarted atomic.Bool
	var clockReadsAfterResponse atomic.Int32
	trust := p.Trust(t, func(c *identity.Config) {
		c.Now = func() time.Time {
			if responseStarted.Load() && clockReadsAfterResponse.Add(1) == interruptAtRead {
				interrupt()
			}
			return time.Unix(p.Clock.Load(), 0)
		}
	})
	ex := newTestExchanger(t, trust, exchangeTimeout)
	subject := p.authenticatedContext(t, trust, p.signSubject(t, "invitations.get", 60))
	ctx, cancel := context.WithCancel(subject)
	defer cancel()
	raw := p.signExchanged(t, map[string]any{"scope": "invitations.get"})
	p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
		responseStarted.Store(true)
		_ = json.MarshalWrite(w, map[string]string{
			"access_token": raw, "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})
	interrupt = cancel
	if errors.Is(want, context.DeadlineExceeded) {
		timer, stop := context.WithTimeout(t.Context(), exchangeTimeout)
		defer stop()
		deadline, _ := timer.Deadline()
		ctx = pendingCancellation{Context: ctx, deadline: deadline}
		interrupt = func() { <-timer.Done() }
	}
	creds, err := ex.Exchange(ctx, "invitations.get")
	if !errors.Is(err, want) || clockReadsAfterResponse.Load() < interruptAtRead {
		t.Fatalf("exchange during validation = %v after %d clock reads, want %v", err, clockReadsAfterResponse.Load(), want)
	}
	if errors.Is(want, context.DeadlineExceeded) && ctx.Err() != nil {
		t.Fatalf("exchange deadline canceled caller: %v", ctx.Err())
	}
	if md, err := creds.GetRequestMetadata(ctx); md != nil || !errors.Is(err, identity.ErrInvalid) {
		t.Fatal("canceled exchange returned usable credentials")
	}
}

func TestExchangeClassifiesHeadersWithoutWaitingForBody(t *testing.T) {
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex := newTestExchanger(t, trust, 2*time.Second)
	subject := p.authenticatedContext(t, trust, p.signSubject(t, "invitations.get", 60))
	for _, tc := range []struct {
		name   string
		status int
		length string
		want   error
	}{
		{"oversize_ok", http.StatusOK, "1048576", delegation.ErrInvalidReply},
		{"oversize_bad_request", http.StatusBadRequest, "1048576", delegation.ErrInvalidReply},
		{"unauthorized", http.StatusUnauthorized, "64", identity.ErrUnavailable},
		{"unavailable", http.StatusServiceUnavailable, "64", identity.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", tc.length)
				w.WriteHeader(tc.status)
				_ = http.NewResponseController(w).Flush()
				select {
				case <-r.Context().Done():
				case <-release:
				}
			})
			ctx, cancel := context.WithTimeout(subject, time.Second)
			defer cancel()
			if _, err := ex.Exchange(ctx, "invitations.get"); !errors.Is(err, tc.want) || ctx.Err() != nil {
				t.Fatalf("exchange error = %v, want %v before caller error %v", err, tc.want, ctx.Err())
			}
		})
	}
}

func TestExchangerRejectsBadRepliesAndClassifiesErrors(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	p := newExchangeProvider(t)
	trust := p.trust(t)
	ex := newTestExchanger(t, trust, time.Second)
	subjectRaw := p.signSubject(t, "openid invitations.get invitations.create", 60)
	ctx := p.authenticatedContext(t, trust, subjectRaw)

	const validIssuedType = "urn:ietf:params:oauth:token-type:access_token"
	replyWithClaims := func(overrides map[string]any) map[string]string {
		claims := map[string]any{"scope": "invitations.get"}
		maps.Copy(claims, overrides)
		return map[string]string{
			"access_token": p.signExchanged(t, claims), "token_type": "Bearer", "issued_token_type": validIssuedType,
		}
	}
	token := replyWithClaims(nil)["access_token"]
	p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.MarshalWrite(w, map[string]string{
			"access_token": token, "token_type": "bearer", "issued_token_type": validIssuedType,
		})
	})
	if _, err := ex.Exchange(ctx, "invitations.get"); err != nil {
		t.Fatalf("lowercase ASCII bearer token_type = %v, want nil", err)
	}
	badReplies := map[string]map[string]string{
		"wrong_token_type":    {"access_token": token, "token_type": "MAC", "issued_token_type": validIssuedType},
		"missing_issued_type": {"access_token": token, "token_type": "Bearer"},
		"refresh_returned":    {"access_token": token, "token_type": "Bearer", "issued_token_type": validIssuedType, "refresh_token": "r"},
		"id_token_returned":   {"access_token": token, "token_type": "Bearer", "issued_token_type": validIssuedType, "id_token": "i"},
		"wrong_issued_type":   {"access_token": token, "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:id_token"},

		"changed_subject":           replyWithClaims(map[string]any{"sub": "other-user"}),
		"changed_sid":               replyWithClaims(map[string]any{"sid": "other-sid"}),
		"extended_exp":              replyWithClaims(map[string]any{"exp": p.Clock.Load() + 61}),
		"widened_scope":             replyWithClaims(map[string]any{"scope": "invitations.get extra.scope"}),
		"unrequested_subject_scope": replyWithClaims(map[string]any{"scope": "invitations.get invitations.create"}),
		"returned_openid_scope":     replyWithClaims(map[string]any{"scope": "invitations.get openid"}),
		"missing_req_scope":         replyWithClaims(map[string]any{"scope": "invitations.create"}),
		"missing_azp":               replyWithClaims(map[string]any{"azp": nil}),
	}
	for name, payload := range badReplies {
		t.Run(name, func(t *testing.T) {
			p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.MarshalWrite(w, payload)
			})
			if _, err := ex.Exchange(ctx, "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) {
				t.Fatalf("%s = %v, want ErrInvalidReply", name, err)
			}
		})
	}

	recorder := oteltest.RecordSpans(t)
	checkFailure := func(t *testing.T, exchanger *delegation.Exchanger, want error, outcome string) {
		t.Helper()
		logs := oteltest.CaptureLogs(t)
		spanCtx, span := otel.Tracer("test").Start(ctx, t.Name())
		_, err := exchanger.Exchange(spanCtx, "invitations.get")
		span.End()
		if !errors.Is(err, want) {
			t.Fatalf("exchange error = %v, want %v", err, want)
		}
		logged := logs.String()
		if strings.Count(logged, `"msg":"delegation exchange"`) != 1 ||
			!strings.Contains(logged, `"outcome":"`+outcome+`"`) || !strings.Contains(logged, `"target":"invitations"`) {
			t.Fatalf("want exactly one exchange log with outcome %q, got %s", outcome, logged)
		}
		spans := recorder.Ended()
		if len(spans) == 0 || spans[len(spans)-1].Name() != t.Name() {
			t.Fatal("missing exchange span")
		}
		events := spans[len(spans)-1].Events()
		if len(events) != 1 || events[0].Name != "delegation exchange" ||
			len(events[0].Attributes) != 2 || !slices.Contains(events[0].Attributes, attribute.String("outcome", outcome)) ||
			!slices.Contains(events[0].Attributes, attribute.String("target", "invitations")) {
			t.Fatalf("want exactly one exchange span event with outcome %q, got %+v", outcome, events)
		}
	}

	statusCases := []struct {
		name    string
		status  int
		body    string
		want    error
		outcome string
	}{
		{"invalid_grant", 400, `{"error":"invalid_grant"}`, identity.ErrInvalid, "invalid_grant"},
		{"provider_invalid_token", 400, `{"error":"invalid_request","error_description":"Invalid token"}`, identity.ErrInvalid, "invalid_grant"},
		{"provider_invalid_token_ascii_case", 400, `{"error":"invalid_request","error_description":"INVALID TOKEN"}`, identity.ErrInvalid, "invalid_grant"},
		{"provider_invalid_token_kelvin", 400, "{\"error\":\"invalid_request\",\"error_description\":\"Invalid to\u212aen\"}", delegation.ErrExchangeDenied, "rejected"},
		{"forbidden_invalid_grant", 403, `{"error":"invalid_grant"}`, delegation.ErrExchangeDenied, "rejected"},
		{"forbidden_invalid_token", 403, `{"error":"invalid_request","error_description":"Invalid token"}`, delegation.ErrExchangeDenied, "rejected"},
		{"access_denied", 403, `{"error":"access_denied","error_description":"Client is not within the token audience"}`, delegation.ErrExchangeDenied, "rejected"},
		{"at_limit_forbidden", 403, `{"error":"access_denied"}` + strings.Repeat(" ", 4071), delegation.ErrExchangeDenied, "rejected"},
		{"empty_forbidden", 403, ``, delegation.ErrInvalidReply, "invalid_reply"},
		{"missing_error", 400, `{"error_description":"Invalid token"}`, delegation.ErrInvalidReply, "invalid_reply"},
		{"malformed_forbidden", 403, `{"error":"access_denied","error_description":123}`, delegation.ErrInvalidReply, "invalid_reply"},
		{"oversize_forbidden", 403, `{"error":"access_denied"}` + strings.Repeat(" ", 4096), delegation.ErrInvalidReply, "invalid_reply"},
		{"unsupported_grant_type", 400, `{"error":"unsupported_grant_type"}`, identity.ErrUnavailable, "unavailable"},
		{"unauthorized_client", 400, `{"error":"unauthorized_client"}`, identity.ErrUnavailable, "unavailable"},
		{"audience_not_found", 400, `{"error":"invalid_client","error_description":"Audience not found"}`, identity.ErrUnavailable, "unavailable"},
		{"provider_503", 503, `{"error":"temporarily_unavailable"}`, identity.ErrUnavailable, "unavailable"},
		{"redirect", 302, ``, identity.ErrUnavailable, "unavailable"},
	}
	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
				if tc.status == 302 {
					w.Header().Set("Location", p.URL+"/elsewhere")
				}
				if tc.name == "at_limit_forbidden" {
					w.Header().Set("Content-Length", "4096")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			checkFailure(t, ex, tc.want, tc.outcome)
		})
	}

	t.Run("truncated_error_body", func(t *testing.T) {
		p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
		})
		if _, err := ex.Exchange(ctx, "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("truncated error body = %v, want ErrInvalidReply", err)
		}
	})

	t.Run("oversize", func(t *testing.T) {
		p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat(" ", 5000)))
		})
		if _, err := ex.Exchange(ctx, "invitations.get"); !errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("oversize = %v, want ErrInvalidReply", err)
		}
	})

	shortExchange := newTestExchanger(t, trust, 150*time.Millisecond)
	t.Run("timeout", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		checkFailure(t, shortExchange, context.DeadlineExceeded, "timeout")
	})

	t.Run("canceled", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := ex.Exchange(canceled, "invitations.get"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled = %v, want Canceled", err)
		}
		if strings.Contains(logs.String(), `"unavailable"`) {
			t.Fatalf("canceled exchange logged unavailable: %s", logs.String())
		}
	})

	t.Run("non_200_body_timeout", func(t *testing.T) {
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("{"))
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		checkFailure(t, shortExchange, context.DeadlineExceeded, "timeout")
	})

	t.Run("non_200_body_canceled", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		var wg sync.WaitGroup
		defer wg.Wait()
		headersSent := make(chan struct{})
		signalHeaders := sync.OnceFunc(func() { close(headersSent) })
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		p.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "64")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("{"))
			_ = http.NewResponseController(w).Flush()
			signalHeaders()
			select {
			case <-r.Context().Done():
			case <-release:
			}
		})
		cancelCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		wg.Go(func() {
			select {
			case <-headersSent:
				cancel()
			case <-release:
			}
		})
		if _, err := ex.Exchange(cancelCtx, "invitations.get"); !errors.Is(err, context.Canceled) {
			t.Fatalf("non-200 slow body cancel = %v, want Canceled", err)
		}
		if strings.Contains(logs.String(), `"rejected"`) || strings.Contains(logs.String(), `"unavailable"`) {
			t.Fatalf("canceled non-200 body logged unexpected outcome: %s", logs.String())
		}
	})

	t.Run("jwks_outage_during_exchange_returns_unavailable", func(t *testing.T) {
		const metricName = "auth_source_errors_total"
		if _, ok := oteltest.CollectMetrics(t, reader)[metricName]; ok {
			t.Fatal("token reply failures recorded a verification source error")
		}
		logs := oteltest.CaptureLogs(t)
		rotatedKey := bearertest.NewRSAKey(t, "k2-rotated")
		subjectLong := p.signSubject(t, "openid invitations.get", 300)
		longCtx := p.authenticatedContext(t, trust, subjectLong)

		p.Clock.Add(60)
		now := p.Clock.Load()
		rotatedTok := rotatedKey.Sign(t, "at+jwt", map[string]any{
			"iss": p.URL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
			"sub": "private-user", "sid": "private-sid", "jti": "exch-jti-2", "scope": "invitations.get",
			"iat": now, "exp": now + 30,
		})
		p.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		t.Cleanup(func() { p.SetCertsHandler(nil) })
		p.SetTokenHandler(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.MarshalWrite(w, map[string]any{
				"access_token":      rotatedTok,
				"token_type":        "Bearer",
				"issued_token_type": validIssuedType,
				"expires_in":        30,
			})
		})

		if _, err := ex.Exchange(longCtx, "invitations.get"); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("JWKS outage during exchange = %v, want ErrUnavailable", err)
		}
		if _, err := ex.Exchange(longCtx, "invitations.get"); !errors.Is(err, identity.ErrUnavailable) || errors.Is(err, delegation.ErrInvalidReply) {
			t.Fatalf("JWKS refresh-limited during exchange = %v, want ErrUnavailable", err)
		}
		if !strings.Contains(logs.String(), `"outcome":"unavailable"`) || strings.Contains(logs.String(), `"invalid_reply"`) {
			t.Fatalf("unexpected exchange logs during JWKS outage: %s", logs.String())
		}
		points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), metricName)
		wantLabels := attribute.NewSet(attribute.String("access.reason", "source_unavailable"))
		if len(points) != 1 || points[0].Value != 2 || !points[0].Attributes.Equals(&wantLabels) {
			t.Fatalf("%s = %+v, want two source_unavailable observations", metricName, points)
		}
	})
}

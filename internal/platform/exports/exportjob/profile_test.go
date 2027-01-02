package exportjob_test

import (
	"errors"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres"
)

type filter struct {
	Warehouse string `json:"warehouse"`
}

func TestActorValid(t *testing.T) {
	const (
		tenantID = "019a0000-0000-7000-8000-000000000001"
		userID   = "019a0000-0000-7000-8000-000000000002"
	)
	for _, tc := range []struct {
		name  string
		actor exportjob.Actor
		want  bool
	}{
		{"valid", exportjob.Actor{TenantID: tenantID, UserID: userID}, true},
		{"missing_tenant", exportjob.Actor{UserID: userID}, false},
		{"missing_user", exportjob.Actor{TenantID: tenantID}, false},
		{"bad_tenant", exportjob.Actor{TenantID: "bad", UserID: userID}, false},
		{"bad_user", exportjob.Actor{TenantID: tenantID, UserID: "bad"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.actor.Valid(); got != tc.want {
				t.Fatalf("Actor(%+v).Valid() = %t, want %t", tc.actor, got, tc.want)
			}
		})
	}
}

func TestProfileValidBoundaries(t *testing.T) {
	valid := exportjob.Profile[filter]{
		Queue:          "statements",
		IntentVersion:  1,
		MaxResultBytes: 1,
		ResultTTL:      time.Microsecond,
		Validate:       func(f filter) bool { return f.Warehouse != "" },
	}
	for _, tc := range []struct {
		name   string
		mutate func(*exportjob.Profile[filter])
		want   bool
	}{
		{"min_bounds", func(*exportjob.Profile[filter]) {}, true},
		{"max_result_bytes", func(p *exportjob.Profile[filter]) { p.MaxResultBytes = 1 << 20 }, true},
		{"empty_queue", func(p *exportjob.Profile[filter]) { p.Queue = "" }, false},
		{"invalid_queue", func(p *exportjob.Profile[filter]) { p.Queue = "reports.daily" }, false},
		{"zero_intent_version", func(p *exportjob.Profile[filter]) { p.IntentVersion = 0 }, false},
		{"negative_intent_version", func(p *exportjob.Profile[filter]) { p.IntentVersion = -1 }, false},
		{"zero_max_result_bytes", func(p *exportjob.Profile[filter]) { p.MaxResultBytes = 0 }, false},
		{"negative_max_result_bytes", func(p *exportjob.Profile[filter]) { p.MaxResultBytes = -1 }, false},
		{"oversized_max_result_bytes", func(p *exportjob.Profile[filter]) { p.MaxResultBytes = (1 << 20) + 1 }, false},
		{"zero_result_ttl", func(p *exportjob.Profile[filter]) { p.ResultTTL = 0 }, false},
		{"negative_result_ttl", func(p *exportjob.Profile[filter]) { p.ResultTTL = -time.Microsecond }, false},
		{"submicrosecond_result_ttl", func(p *exportjob.Profile[filter]) { p.ResultTTL = time.Nanosecond }, false},
		{"non_microsecond_multiple_ttl", func(p *exportjob.Profile[filter]) { p.ResultTTL = time.Microsecond + time.Nanosecond }, false},
		{"nil_validate", func(p *exportjob.Profile[filter]) { p.Validate = nil }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := valid
			tc.mutate(&p)
			if got := p.Valid(); got != tc.want {
				t.Fatalf("Profile.Valid() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestRestore(t *testing.T) {
	validations := 0
	p := exportjob.Profile[filter]{
		Queue: "statements", IntentVersion: 1, ResultTTL: 12 * time.Hour, MaxResultBytes: 512 << 10,
		Validate: func(f filter) bool {
			validations++
			return f.Warehouse != ""
		},
	}
	const (
		saved          = `{"filter":{"warehouse":"north"},"lifetime_us":3600000000}`
		maxInputBytes  = 16 << 10
		maxTTLDuration = time.Duration(math.MaxInt64/int64(time.Microsecond)) * time.Microsecond
	)
	exactLimit := strings.Repeat(" ", maxInputBytes-len(saved)) + saved
	for _, tc := range []struct {
		name    string
		raw     string
		wantTTL time.Duration
	}{
		{"unbound", saved, time.Hour},
		{"bound_request", `{"filter":{"warehouse":"north"},"lifetime_us":3600000000,"request":{"operation":"shipping.statement","key":"019a0000-0000-7000-8000-000000000001"}}`, time.Hour},
		{"exact_input_limit", exactLimit, time.Hour},
		{"max_lifetime", `{"filter":{"warehouse":"north"},"lifetime_us":9223372036854775}`, maxTTLDuration},
	} {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			f, ttl, err := p.Restore(1, []byte(tc.raw))
			if err != nil || f.Warehouse != "north" || ttl != tc.wantTTL {
				t.Fatalf("restore %s: %v %v %v", tc.name, f, ttl, err)
			}
		})
	}
	for _, tc := range []struct {
		name        string
		profile     exportjob.Profile[filter]
		version     int64
		raw         string
		validations int
	}{
		{"invalid_profile", exportjob.Profile[filter]{}, 1, saved, 0},
		{"wrong_version", p, 2, saved, 0},
		{"oversized_input", p, 1, " " + exactLimit, 0},
		{"missing_lifetime", p, 1, `{"filter":{"warehouse":"north"}}`, 0},
		{"zero_lifetime", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":0}`, 0},
		{"negative_lifetime", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":-1}`, 0},
		{"overflowing_lifetime", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":9223372036854776}`, 0},
		{"invalid_filter", p, 1, `{"filter":{},"lifetime_us":1}`, 1},
		{"empty_request", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{}}`, 0},
		{"missing_operation", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"019a0000-0000-7000-8000-000000000001"}}`, 0},
		{"invalid_operation", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"019a0000-0000-7000-8000-000000000001","operation":"BAD OP"}}`, 0},
		{"invalid_key", p, 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"bad","operation":"shipping.statement"}}`, 0},
		{"unknown_member", p, 1, `{"filter":{"warehouse":"north","extra":true},"lifetime_us":1}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validations = 0
			f, ttl, err := tc.profile.Restore(tc.version, []byte(tc.raw))
			if f != (filter{}) || ttl != 0 || !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("restore = %v %v %v, want zero input and %v", f, ttl, err, postgres.ErrTarget)
			}
			if validations != tc.validations {
				t.Fatalf("validated the filter %d times, want %d", validations, tc.validations)
			}
		})
	}
}

func TestSchemaConstantsMatchInstalledDDL(t *testing.T) {
	ddl, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	text := string(ddl)

	var ddlStates []string
	remaining := text
	for {
		_, after, found := strings.Cut(remaining, "status = '")
		if !found {
			break
		}
		state, tail, closed := strings.Cut(after, "'")
		if !closed {
			t.Fatal("unterminated status literal in schema.sql")
		}
		if !slices.Contains(ddlStates, state) {
			ddlStates = append(ddlStates, state)
		}
		remaining = tail
	}
	statePairs := []struct{ got, want string }{
		{exportjob.StatePending, "pending"},
		{exportjob.StateSucceeded, "succeeded"},
		{exportjob.StateFailed, "failed"},
	}
	var goStates []string
	for _, pair := range statePairs {
		if pair.got != pair.want {
			t.Fatalf("state constant = %q, want %q", pair.got, pair.want)
		}
		goStates = append(goStates, pair.got)
	}
	slices.Sort(ddlStates)
	slices.Sort(goStates)
	if !slices.Equal(goStates, ddlStates) {
		t.Fatalf("state constants = %v, schema.sql has %v", goStates, ddlStates)
	}

	_, rest, found := strings.Cut(text, "failure_code text CHECK (failure_code IN (")
	list, _, closed := strings.Cut(rest, "))")
	if !found || !closed {
		t.Fatal("missing failure_code CHECK constraint in schema.sql")
	}
	var ddlCodes []string
	for part := range strings.SplitSeq(list, ",") {
		ddlCodes = append(ddlCodes, strings.Trim(strings.TrimSpace(part), "'"))
	}
	codePairs := []struct{ got, want string }{
		{exportjob.FailureAttemptsExhausted, "attempts_exhausted"},
		{exportjob.FailureExecutionLost, "execution_lost"},
		{exportjob.FailureResultTooLarge, "result_too_large"},
		{exportjob.FailureAccessRevoked, "access_revoked"},
	}
	var goCodes []string
	for _, pair := range codePairs {
		if pair.got != pair.want {
			t.Fatalf("failure code constant = %q, want %q", pair.got, pair.want)
		}
		goCodes = append(goCodes, pair.got)
	}
	slices.Sort(ddlCodes)
	slices.Sort(goCodes)
	if !slices.Equal(goCodes, ddlCodes) {
		t.Fatalf("failure code constants = %v, schema.sql has %v", goCodes, ddlCodes)
	}
}

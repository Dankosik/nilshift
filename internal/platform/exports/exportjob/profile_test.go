package exportjob_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres"
)

type filter struct {
	Warehouse string `json:"warehouse"`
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
	for _, saved := range []string{
		`{"filter":{"warehouse":"north"},"lifetime_us":3600000000}`,
		`{"filter":{"warehouse":"north"},"lifetime_us":3600000000,"request":{"operation":"shipping.statement","key":"019a0000-0000-7000-8000-000000000001"}}`,
	} {
		f, ttl, err := p.Restore(1, []byte(saved))
		if err != nil || f.Warehouse != "north" || ttl != time.Hour {
			t.Fatalf("restore %s: %v %v %v", saved, f, ttl, err)
		}
	}
	const saved = `{"filter":{"warehouse":"north"},"lifetime_us":3600000000}`
	for _, tc := range []struct {
		name        string
		version     int64
		raw         string
		validations int
	}{
		{"wrong_version", 2, saved, 0},
		{"oversized_input", 1, strings.Repeat(" ", 16<<10) + saved, 0},
		{"missing_lifetime", 1, `{"filter":{"warehouse":"north"}}`, 0},
		{"overflowing_lifetime", 1, `{"filter":{"warehouse":"north"},"lifetime_us":9223372036854775807}`, 0},
		{"invalid_filter", 1, `{"filter":{},"lifetime_us":1}`, 1},
		{"empty_request", 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{}}`, 0},
		{"missing_operation", 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"019a0000-0000-7000-8000-000000000001"}}`, 0},
		{"invalid_operation", 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"019a0000-0000-7000-8000-000000000001","operation":"BAD OP"}}`, 0},
		{"invalid_key", 1, `{"filter":{"warehouse":"north"},"lifetime_us":1,"request":{"key":"bad","operation":"shipping.statement"}}`, 0},
		{"unknown_member", 1, `{"filter":{"warehouse":"north","extra":true},"lifetime_us":1}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validations = 0
			f, ttl, err := p.Restore(tc.version, []byte(tc.raw))
			if f != (filter{}) || ttl != 0 || !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("restore = %v %v %v, want zero input and %v", f, ttl, err, postgres.ErrTarget)
			}
			if validations != tc.validations {
				t.Fatalf("validated the filter %d times, want %d", validations, tc.validations)
			}
		})
	}
}

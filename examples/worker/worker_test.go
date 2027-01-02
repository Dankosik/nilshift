package worker_test

import (
	"errors"
	"strings"
	"testing"
	"uuid"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/proc"
)

func TestHoldInputValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		in      worker.HoldInput
		wantErr error
	}{
		{"valid", worker.HoldInput{SKU: "SKU-100", Quantity: 3}, nil},
		{"max_sku", worker.HoldInput{SKU: strings.Repeat("A", 64), Quantity: 1}, nil},
		{"empty_sku", worker.HoldInput{SKU: "", Quantity: 1}, worker.ErrInvalidHold},
		{"whitespace_sku", worker.HoldInput{SKU: "SKU 100", Quantity: 1}, worker.ErrInvalidHold},
		{"control_sku", worker.HoldInput{SKU: "SKU\n100", Quantity: 1}, worker.ErrInvalidHold},
		{"overlong_sku", worker.HoldInput{SKU: strings.Repeat("A", 65), Quantity: 1}, worker.ErrInvalidHold},
		{"zero_quantity", worker.HoldInput{SKU: "SKU-100", Quantity: 0}, worker.ErrInvalidHold},
		{"negative_quantity", worker.HoldInput{SKU: "SKU-100", Quantity: -2}, worker.ErrInvalidHold},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := tc.in.Validate(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("HoldInput(%+v).Validate() = %v, want %v", tc.in, err, tc.wantErr)
			}
		})
	}
}

func TestReleaseHoldArgsRoutingAndValidation(t *testing.T) {
	t.Parallel()
	validID := uuid.New().String()
	args := worker.ReleaseHoldArgs{HoldID: validID}
	if args.Kind() != worker.JobKind {
		t.Fatalf("Kind() = %q, want %q", args.Kind(), worker.JobKind)
	}
	opts := args.InsertOpts()
	if opts.Queue != worker.Queue || opts.MaxAttempts != 3 {
		t.Fatalf("InsertOpts() = %+v, want queue=%q max_attempts=3", opts, worker.Queue)
	}
	if err := args.Validate(); err != nil {
		t.Fatalf("valid UUID rejected: %v", err)
	}
	for _, bad := range []string{"", "not-a-uuid", strings.ToUpper(validID), uuid.Nil().String()} {
		if err := (worker.ReleaseHoldArgs{HoldID: bad}).Validate(); !errors.Is(err, worker.ErrInvalidHold) {
			t.Fatalf("Validate(%q) = %v, want ErrInvalidHold", bad, err)
		}
	}
}

func TestWorkerRegistryAndCommandFailClosed(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, 1, 4} {
		r, err := worker.Registry(count)
		if err != nil || r == nil {
			t.Fatalf("Registry(%d) = (%v, %v), want valid registry", count, r, err)
		}
		if err := r.Validate(); err != nil {
			t.Fatalf("Registry(%d).Validate() = %v", count, err)
		}
	}
	for _, bad := range []int{-1, river.QueueNumWorkersMax + 1} {
		if r, err := worker.Registry(bad); r != nil || !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("Registry(%d) = (%v, %v), want jobs.ErrConfig", bad, r, err)
		}
		if err := (worker.Config{MaxWorkers: bad}).Validate(); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("Config{MaxWorkers: %d}.Validate() = %v, want jobs.ErrConfig", bad, err)
		}
		if err := worker.Command("").Run(t.Context(), worker.Config{MaxWorkers: bad}); !errors.Is(err, jobs.ErrConfig) {
			t.Fatalf("Command.Run(MaxWorkers=%d) = %v, want jobs.ErrConfig", bad, err)
		}
	}
}

func TestZeroProducerAndInvalidArgsFailClosed(t *testing.T) {
	t.Parallel()
	var zero worker.Producer
	if got, err := zero.PlaceHold(t.Context(), worker.HoldInput{SKU: "SKU-1", Quantity: 1}); !errors.Is(err, jobs.ErrRegistry) || got != (worker.PlacedHold{}) {
		t.Fatalf("zero Producer.PlaceHold = (%+v, %v), want ErrRegistry", got, err)
	}
	if err := zero.CaptureHold(t.Context(), uuid.New().String()); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("zero Producer.CaptureHold = %v, want ErrRegistry", err)
	}
	if p, err := worker.Attach(nil, nil); p != nil || !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("Attach(nil, nil) = (%v, %v), want proc.ErrRegistration", p, err)
	}

	cancelErr := worker.ApplyRelease(t.Context(), nil, worker.ReleaseHoldArgs{HoldID: "bad-id"})
	if _, ok := errors.AsType[*rivertype.JobCancelError](cancelErr); !ok || !errors.Is(cancelErr, worker.ErrInvalidHold) {
		t.Fatalf("ApplyRelease(bad-id) = %v, want JobCancel(ErrInvalidHold)", cancelErr)
	}
	if err := worker.ApplyRelease(t.Context(), nil, worker.ReleaseHoldArgs{HoldID: uuid.New().String()}); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("ApplyRelease(nil tx) = %v, want jobs.ErrRegistry", err)
	}
	if ok, err := worker.ConfirmRelease(t.Context(), nil, worker.ReleaseHoldArgs{HoldID: "bad-id"}); ok || err != nil {
		t.Fatalf("ConfirmRelease(bad-id) = (%t, %v), want (false, nil)", ok, err)
	}
	if ok, err := worker.ConfirmRelease(t.Context(), nil, worker.ReleaseHoldArgs{HoldID: uuid.New().String()}); ok || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("ConfirmRelease(nil tx) = (%t, %v), want (false, jobs.ErrRegistry)", ok, err)
	}
}

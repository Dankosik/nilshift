package rpcstatus_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcstatus"
)

func TestPublic(t *testing.T) {
	if got := rpcstatus.Public(nil); got != nil {
		t.Fatalf("Public(nil) = %v, want nil", got)
	}
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "grpc_status_strips_private_message",
			err:  status.Error(codes.PermissionDenied, "secret db role denied"),
			want: codes.PermissionDenied,
		},
		{
			name: "grpc_unknown_strips_private_message",
			err:  status.Error(codes.Unknown, "secret unknown detail"),
			want: codes.Unknown,
		},
		{
			name: "context_canceled",
			err:  context.Canceled,
			want: codes.Canceled,
		},
		{
			name: "context_deadline_exceeded",
			err:  context.DeadlineExceeded,
			want: codes.DeadlineExceeded,
		},
		{
			name: "wrapped_context_deadline_exceeded",
			err:  fmt.Errorf("secret query timed out: %w", context.DeadlineExceeded),
			want: codes.DeadlineExceeded,
		},
		{
			name: "wrapped_context_canceled",
			err:  fmt.Errorf("secret stream aborted: %w", context.Canceled),
			want: codes.Canceled,
		},
		{
			name: "plain_error_maps_to_unknown",
			err:  errors.New("secret sql syntax error"),
			want: codes.Unknown,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := rpcstatus.Public(tc.err)
			st, ok := status.FromError(got)
			if !ok {
				t.Fatalf("Public(%v) did not return a gRPC status: %v", tc.err, got)
			}
			if st.Code() != tc.want {
				t.Fatalf("code = %v, want %v", st.Code(), tc.want)
			}
			if st.Message() != tc.want.String() {
				t.Fatalf("message = %q, want %q", st.Message(), tc.want.String())
			}
		})
	}
}

func TestUncommitted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trailer metadata.MD
		want    bool
	}{
		{"nil", nil, false},
		{"empty", metadata.MD{}, false},
		{"unrelated", metadata.Pairs("other", "uncommitted"), false},
		{"different_value", metadata.Pairs("write-outcome", "committed"), false},
		{"blank_value", metadata.Pairs("write-outcome", ""), false},
		{"exact", metadata.Pairs("write-outcome", "uncommitted"), true},
		{"mixed_values", metadata.Pairs("write-outcome", "other", "write-outcome", "uncommitted"), false},
		{"conflicting", metadata.Pairs("write-outcome", "uncommitted", "write-outcome", "committed"), false},
		{"duplicate", metadata.Pairs("write-outcome", "uncommitted", "write-outcome", "uncommitted"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := rpcstatus.Uncommitted(tc.trailer); got != tc.want {
				t.Fatalf("Uncommitted(%v) = %t, want %t", tc.trailer, got, tc.want)
			}
		})
	}
}

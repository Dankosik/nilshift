// Package unary executes delegated unary gRPC calls with RFC 8693 token
// exchange, write-budget enforcement, uncommitted-outcome tracking, and HTTP
// RFC 9457 error mapping.
package unary

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/rpc/peerclient"
	"example.com/backend/internal/platform/service/configerr"
)

// Destination configures the mutual TLS peer endpoint and write budget for a
// delegated RPC [Target].
type Destination struct {
	// Caller supplies the calling server's timeout and message-size limits.
	Caller rpcclient.Caller
	// Peer identifies the downstream owner gRPC address and per-call timeout.
	Peer rpcclient.Target
	// TLS supplies the mTLS CA bundle and client certificate/key paths.
	TLS rpctls.TLS
	// ServerName is the expected lowercase DNS SAN of the owner gRPC server.
	ServerName string
	// MinWriteBudget is the minimum remaining deadline required before and
	// after token exchange to dispatch a [Write] call; must be strictly less
	// than Peer.TimeoutMillis.
	MinWriteBudget time.Duration
}

func (d Destination) hasOwnerTime() bool {
	if d.MinWriteBudget < 0 || d.Peer.TimeoutMillis <= 0 || d.Peer.TimeoutMillis > math.MaxInt64/int64(time.Millisecond) {
		return false
	}
	return time.Duration(d.Peer.TimeoutMillis)*time.Millisecond > d.MinWriteBudget
}

// Target pairs a typed gRPC client C with a [delegation.Exchanger] and
// outbound write-budget and message-size limits.
type Target[C any] struct {
	exchanger      *delegation.Exchanger
	client         C
	minWriteBudget time.Duration
	maxBytes       int
}

// Open opens a mutual TLS gRPC connection to d, wraps it with newClient, and
// binds ex. The exchanger name must satisfy the peer client identifier rule
// (lowercase ASCII starting with a letter, up to 32 characters). The caller
// owns closing the returned [*grpc.ClientConn].
func Open[C any](ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], *grpc.ClientConn, error) {
	if ex.Name() == "" {
		return nil, nil, errors.New("delegation requires a configured target")
	}
	target, conn, err := openClient(ex.Name(), d, newClient)
	if err != nil {
		return nil, nil, err
	}
	target.exchanger = ex
	return target, conn, nil
}

func openClient[C any](name string, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], *grpc.ClientConn, error) {
	if newClient == nil {
		return nil, nil, errors.New("delegation requires a client constructor")
	}
	if !d.hasOwnerTime() {
		return nil, nil, errors.New("delegation requires time for the owner operation")
	}
	conn, err := rpcclient.ConnectTLS(name, d.Caller, d.Peer, d.TLS, d.ServerName)
	if err != nil {
		return nil, nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = conn.Close()
		}
	}()
	client := newClient(conn)
	if any(client) == nil {
		return nil, nil, fmt.Errorf("missing delegated RPC client: %w", configerr.ErrAssembly)
	}
	owned = false
	return &Target[C]{client: client, minWriteBudget: d.MinWriteBudget, maxBytes: int(d.Caller.MaxBytes)}, conn, nil
}

// Attach opens a mutual TLS peer connection, registers it on life as
// [peerclient.Required] (closing on shutdown and gating readiness), and
// initializes the [delegation.Exchanger] from trust and cfg.
func Attach[C any](ctx context.Context, life *proc.Scope, trust *identity.Trust, cfg delegation.ExchangerConfig, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], error) {
	target, conn, err := openClient(cfg.Name, d, newClient)
	if err != nil {
		return nil, err
	}
	if _, err := peerclient.Attach(life, conn, peerclient.Required); err != nil {
		return nil, err
	}
	target.exchanger, err = delegation.NewExchanger(ctx, trust, cfg)
	if err != nil {
		return nil, err
	}
	return target, nil
}

// Valid reports whether t is non-nil and bound to an initialized exchanger.
func (t *Target[C]) Valid() bool {
	return t != nil && t.exchanger != nil
}

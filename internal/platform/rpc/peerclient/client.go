// Package peerclient binds outbound gRPC peer connections to a [*proc.Scope]
// for lifecycle cleanup and optional readiness health checks.
package peerclient

import (
	"context"
	"errors"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

// Requirement specifies whether a peer connection gates process readiness.
// The zero value is invalid and rejected during attachment.
type Requirement uint8

const (
	// Required registers a gRPC health check on the process scope so startup
	// and readiness require the peer to report SERVING.
	Required Requirement = iota + 1
	// Optional manages connection cleanup without gating process readiness.
	Optional
)

func (r Requirement) valid() bool {
	return r == Required || r == Optional
}

// Destination identifies a mutual TLS gRPC peer endpoint.
type Destination struct {
	// Name labels the peer in logs and OpenTelemetry attributes.
	Name string
	// Peer configures the dial target host:port and per-call timeout.
	Peer service.Peer
	// TLS supplies the explicit CA bundle and client certificate/key paths.
	TLS rpctls.TLS
	// ServerName is the exact lowercase DNS SAN expected on the server certificate.
	ServerName string
}

// Local connects to a plaintext loopback peer via [rpcclient.ConnectLocal] and
// attaches the connection to life.
func Local(life *proc.Scope, c service.LocalConfig, name string, target service.Peer, requirement Requirement) (*grpc.ClientConn, error) {
	if !requirement.valid() {
		return nil, configerr.ErrAssembly
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	conn, err := rpcclient.ConnectLocal(name, c.Server().Caller(), target)
	if err != nil {
		return nil, err
	}
	return Attach(life, conn, requirement)
}

// TLS connects to a mutual TLS peer via [rpcclient.ConnectTLS] and attaches
// the connection to life.
func TLS(life *proc.Scope, caller service.Caller, d Destination, requirement Requirement) (*grpc.ClientConn, error) {
	if !requirement.valid() {
		return nil, configerr.ErrAssembly
	}
	conn, err := rpcclient.ConnectTLS(d.Name, caller, d.Peer, d.TLS, d.ServerName)
	if err != nil {
		return nil, err
	}
	return Attach(life, conn, requirement)
}

// WorkerTLS connects a background worker to a mutual TLS peer via
// [rpcclient.ConnectWorkerTLS] (without caller deadline reserve) and attaches
// the connection to life.
func WorkerTLS(life *proc.Scope, maxBytes int64, d Destination, requirement Requirement) (*grpc.ClientConn, error) {
	if !requirement.valid() {
		return nil, configerr.ErrAssembly
	}
	conn, err := rpcclient.ConnectWorkerTLS(d.Name, maxBytes, d.Peer, d.TLS, d.ServerName)
	if err != nil {
		return nil, err
	}
	return Attach(life, conn, requirement)
}

// Attach transfers ownership of conn to life so it closes during shutdown, and
// registers a readiness health check when requirement is [Required]. If
// requirement is invalid, Attach closes conn before returning an error.
func Attach(life *proc.Scope, conn *grpc.ClientConn, requirement Requirement) (*grpc.ClientConn, error) {
	if conn == nil {
		return nil, configerr.ErrAssembly
	}
	if !requirement.valid() {
		return nil, errors.Join(configerr.ErrAssembly, conn.Close())
	}
	if err := life.OwnCloser(conn); err != nil {
		return nil, err
	}
	if requirement == Required {
		if err := life.Require(health(conn)); err != nil {
			return nil, err
		}
	}
	return conn, nil
}

// ErrUnavailable is returned by an attached [Required] peer health check when
// the peer does not report SERVING.
var ErrUnavailable = errors.New("peer_unavailable")

func health(conn *grpc.ClientConn) func(context.Context) error {
	return func(ctx context.Context) error {
		if !rpcclient.Ready(ctx, conn) {
			return ErrUnavailable
		}
		return nil
	}
}

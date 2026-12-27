package unary

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/peerclient"
	"example.com/backend/internal/platform/proc"
)

type Destination struct {
	Name           string
	Caller         rpcclient.Caller
	Peer           rpcclient.Target
	TLS            rpctls.TLS
	ServerName     string
	MinimumTimeout time.Duration
}

type Target[C any] struct {
	exchanger      *delegation.Exchanger
	name           string
	client         C
	minimumTimeout time.Duration
}

func Open[C any](ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], *grpc.ClientConn, error) {
	if !ex.HasTarget(d.Name) {
		return nil, nil, errors.New("delegation requires a configured target")
	}
	if newClient == nil {
		return nil, nil, errors.New("delegation requires a client constructor")
	}
	if d.MinimumTimeout < 0 || d.Peer.TimeoutMillis <= d.MinimumTimeout.Milliseconds() {
		return nil, nil, errors.New("delegation requires time for the owner operation")
	}
	conn, err := rpcclient.ConnectTLS(d.Name, d.Caller, d.Peer, d.TLS, d.ServerName)
	if err != nil {
		return nil, nil, err
	}
	client := newClient(conn)
	if any(client) == nil {
		_ = conn.Close()
		return nil, nil, errors.New("missing delegated RPC client")
	}
	return &Target[C]{exchanger: ex, name: d.Name, client: client, minimumTimeout: d.MinimumTimeout}, conn, nil
}

func Attach[C any](life *proc.Scope, ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], error) {
	target, conn, err := Open(ex, d, newClient)
	if err != nil {
		return nil, err
	}
	if err := life.OnClose(func(context.Context) error { return conn.Close() }); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	if err := life.Require(peerclient.Health(conn)); err != nil {
		return nil, err
	}
	return target, nil
}

func (t *Target[C]) Valid() bool {
	return t != nil && t.exchanger != nil
}

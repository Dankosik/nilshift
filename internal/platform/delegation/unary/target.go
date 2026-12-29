package unary

import (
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
	Caller         rpcclient.Caller
	Peer           rpcclient.Target
	TLS            rpctls.TLS
	ServerName     string
	MinWriteBudget time.Duration
}

type Target[C any] struct {
	exchanger      *delegation.Exchanger
	client         C
	minWriteBudget time.Duration
	maxBytes       int
}

func Open[C any](ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], *grpc.ClientConn, error) {
	if ex.Name() == "" {
		return nil, nil, errors.New("delegation requires a configured target")
	}
	if newClient == nil {
		return nil, nil, errors.New("delegation requires a client constructor")
	}
	if d.MinWriteBudget < 0 || d.Peer.TimeoutMillis <= d.MinWriteBudget.Milliseconds() {
		return nil, nil, errors.New("delegation requires time for the owner operation")
	}
	conn, err := rpcclient.ConnectTLS(ex.Name(), d.Caller, d.Peer, d.TLS, d.ServerName)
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
		return nil, nil, errors.New("missing delegated RPC client")
	}
	owned = false
	return &Target[C]{exchanger: ex, client: client, minWriteBudget: d.MinWriteBudget, maxBytes: int(d.Caller.MaxBytes)}, conn, nil
}

func Attach[C any](life *proc.Scope, ex *delegation.Exchanger, d Destination, newClient func(grpc.ClientConnInterface) C) (*Target[C], error) {
	target, conn, err := Open(ex, d, newClient)
	if err != nil {
		return nil, err
	}
	if _, err := peerclient.Attach(life, conn, peerclient.Required); err != nil {
		return nil, err
	}
	return target, nil
}

func (t *Target[C]) Valid() bool {
	return t != nil && t.exchanger != nil
}

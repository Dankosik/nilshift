package peerclient

import (
	"context"
	"errors"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func Local(life *proc.Scope, c service.LocalConfig, name string, target service.Peer) (*grpc.ClientConn, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	caller := rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
	conn, err := rpcclient.ConnectLocal(name, caller, target)
	if err != nil {
		return nil, err
	}
	if err := life.OnClose(func(context.Context) error { return conn.Close() }); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return conn, nil
}

var ErrUnavailable = errors.New("peer_unavailable")

func Health(conn *grpc.ClientConn) func(context.Context) error {
	return func(ctx context.Context) error {
		if !rpcclient.Ready(ctx, conn) {
			return ErrUnavailable
		}
		return nil
	}
}

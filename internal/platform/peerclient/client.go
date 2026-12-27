package peerclient

import (
	"context"
	"errors"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func RequiredLocal(life *proc.Scope, c service.LocalConfig, name string, target service.Peer) (*grpc.ClientConn, error) {
	conn, err := OptionalLocal(life, c, name, target)
	if err != nil {
		return nil, err
	}
	if err := life.Require(Health(conn)); err != nil {
		return nil, err
	}
	return conn, nil
}

func OptionalLocal(life *proc.Scope, c service.LocalConfig, name string, target service.Peer) (*grpc.ClientConn, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	conn, err := rpcclient.ConnectLocal(name, c.Server().Caller(), target)
	if err != nil {
		return nil, err
	}
	if err := life.OwnCloser(conn); err != nil {
		return nil, err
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

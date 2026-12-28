package peerclient

import (
	"context"
	"errors"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

type Requirement uint8

const (
	Required Requirement = iota + 1
	Optional
)

func (r Requirement) valid() bool {
	return r == Required || r == Optional
}

type Destination struct {
	Name       string
	Peer       service.Peer
	TLS        rpctls.TLS
	ServerName string
}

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

var ErrUnavailable = errors.New("peer_unavailable")

func health(conn *grpc.ClientConn) func(context.Context) error {
	return func(ctx context.Context) error {
		if !rpcclient.Ready(ctx, conn) {
			return ErrUnavailable
		}
		return nil
	}
}

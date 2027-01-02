package rpcstatus

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	WriteOutcomeTrailer = "write-outcome"
	OutcomeUncommitted  = "uncommitted"
)

func Uncommitted(trailer metadata.MD) bool {
	values := trailer.Get(WriteOutcomeTrailer)
	return len(values) == 1 && values[0] == OutcomeUncommitted
}

func Public(err error) error {
	if err == nil {
		return nil
	}
	code := status.Code(err)
	if code == codes.Unknown {
		code = status.FromContextError(err).Code()
	}
	return status.Error(code, code.String())
}

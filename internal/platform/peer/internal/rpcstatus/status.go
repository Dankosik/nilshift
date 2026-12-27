package rpcstatus

import (
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	WriteOutcomeTrailer = "write-outcome"
	OutcomeUncommitted  = "uncommitted"
)

func Uncommitted(trailer metadata.MD) bool {
	return slices.Contains(trailer.Get(WriteOutcomeTrailer), OutcomeUncommitted)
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

package main

import (
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
	"example.com/backend/tests/contract/rpc/rates"
)

func main() {
	peerapi.MainLocal("rates", "tests/contract/rpc/rates/etc/rates.yaml", func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates.Service{})
	})
}

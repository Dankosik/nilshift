package main

import (
	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates"
	"example.com/backend/internal/platform/peerapi"
)

func main() {
	peerapi.MainLocal("rates", "examples/rpc/rates/etc/rates.yaml", func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates.Service{})
	})
}

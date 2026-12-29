package main

import (
	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/tests/contract/rpc/catalog"
	"example.com/backend/tests/contract/rpc/gen/catalogv1"
)

func main() {
	peerapi.MainLocal("catalog", "tests/contract/rpc/catalog/etc/catalog.yaml", func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, catalog.Service{AmountMinor: 12345})
	})
}

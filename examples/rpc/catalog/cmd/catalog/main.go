package main

import (
	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peerapi"
)

func main() {
	peerapi.MainLocal("catalog", "examples/rpc/catalog/etc/catalog.yaml", func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, catalog.Service{AmountMinor: 12345})
	})
}

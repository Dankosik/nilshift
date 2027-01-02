package main

import (
	"example.com/backend/examples/rpc"
	"example.com/backend/internal/platform/rpc/peerapi"
)

func main() {
	peerapi.Main("pricing", "examples/rpc/cmd/api/rpc.yaml", rpc.Methods, rpc.Register)
}

package main

import (
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/tests/integration/shipments/owner"
)

func main() {
	opts := owner.Options()
	opts.ConfigFile = "shipments.yaml"
	delegatedrpc.Main(opts, owner.Check, owner.Mount)
}

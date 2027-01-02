package main

import (
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/tests/integration/shipments/owner"
)

func main() {
	delegatedrpc.Main("shipments.yaml", owner.Options(), owner.Check, owner.Mount)
}

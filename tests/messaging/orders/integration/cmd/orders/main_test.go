//go:build integration

package main

import (
	"testing"

	"example.com/backend/internal/platform/service"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	c, err := service.Load[config]("../../../etc/orders.yaml")
	if err != nil {
		t.Fatalf("load orders.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8080" || c.Peers.Catalog.Target != "127.0.0.1:8090" || c.Postgres.Database != "orders" {
		t.Fatalf("unexpected orders.yaml values: %+v", c)
	}
}

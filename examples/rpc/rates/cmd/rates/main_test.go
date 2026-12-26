package main

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	c, err := local.Load[local.Config]("../../etc/rates.yaml")
	if err != nil {
		t.Fatalf("load rates.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8081" {
		t.Fatalf("unexpected rates.yaml values: %+v", c)
	}
}

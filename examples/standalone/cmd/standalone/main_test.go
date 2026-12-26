package main_test

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestLoadsCheckedInConfig(t *testing.T) {
	c, err := local.Load[local.Config]("../../etc/standalone.yaml")
	if err != nil {
		t.Fatalf("load standalone.yaml: %v", err)
	}
	if c.ListenOn != "127.0.0.1:8082" || c.MaxBytes != 4096 {
		t.Fatalf("unexpected standalone.yaml values: %+v", c)
	}
}

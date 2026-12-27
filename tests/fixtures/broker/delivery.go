//go:build integration

package broker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func StartDelivery(t testing.TB) *Server {
	t.Helper()
	s := prepare(t, false)
	names := strings.NewReplacer("orders.drafted.v1", "shipments.moved.v1", "ORDERS", "SHIPMENTS", "ORDER_DRAFTED", "MOVE")
	for _, file := range []string{"nats.conf", "publication.conf", "orders.json", "audit.json", "second.json"} {
		path := filepath.Join(s.dir, file)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(names.Replace(string(data))), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s.Restart(t)
	c := s.openProvisioner(t)
	defer c.Conn.Close()
	s.createStream(t, c, "orders.json")
	s.createConsumer(t, c, "SHIPMENTS", "audit.json")
	s.createConsumer(t, c, "SHIPMENTS", "second.json")
	return s
}

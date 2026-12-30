//go:build integration

package main

import (
	"bytes"
	"net"
	"testing"
)

func TestCatalogConfigurationBeforeListen(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("CATALOG_ADDR", listener.Addr().String())
	const required = "catalog configuration_invalid component=config field=-f reason=required\n"
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "catalog listen_failed\n"},
		{[]string{"-f", "private-path", "-f", "other-path"}, "catalog configuration_invalid component=config field=-f reason=conflict\n"},
		{[]string{"-f="}, required},
		{[]string{"--"}, required},
	} {
		var stderr bytes.Buffer
		if code := command(t.Context(), tc.args, &stderr); code != 1 || stderr.String() != tc.want {
			t.Errorf("args %q: exit %d, stderr %q, want exit 1 and %q", tc.args, code, stderr.String(), tc.want)
		}
	}
}

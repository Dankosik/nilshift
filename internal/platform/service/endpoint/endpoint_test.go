package endpoint_test

import (
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/endpoint"
)

func TestListener(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		address string
		want    netip.AddrPort
	}{
		{"127.0.0.1:1", netip.MustParseAddrPort("127.0.0.1:1")},
		{"0.0.0.0:8080", netip.MustParseAddrPort("0.0.0.0:8080")},
		{"[::]:443", netip.MustParseAddrPort("[::]:443")},
		{"[::1]:8443", netip.MustParseAddrPort("[::1]:8443")},
		{"[2001:db8::1]:65535", netip.MustParseAddrPort("[2001:db8::1]:65535")},
	} {
		got, err := endpoint.Listener(tc.address)
		if err != nil || got != tc.want {
			t.Errorf("Listener(%q) = (%v, %v), want (%v, nil)", tc.address, got, err, tc.want)
		}
	}

	for _, address := range []string{
		"",
		":8080",
		"127.0.0.1",
		"127.0.0.1:",
		"127.0.0.1:0",
		"127.0.0.1:080",
		"127.0.0.1:65536",
		"localhost:8080",
		"api.internal:8080",
		"[127.0.0.1]:8080",
		"[2001:0db8::1]:8080",
		"[::1%lo0]:8080",
		"[::ffff:127.0.0.1]:8080",
		"224.0.0.1:8080",
		"[ff02::1]:8080",
		" 127.0.0.1:8080",
	} {
		if got, err := endpoint.Listener(address); err == nil || got.IsValid() || (address != "" && strings.Contains(err.Error(), address)) {
			t.Errorf("Listener(%q) = (%v, %v), want redacted error", address, got, err)
		}
	}
}

func TestTarget(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		address, host string
		port          uint16
	}{
		{"127.0.0.1:1", "127.0.0.1", 1},
		{"[2001:db8::1]:65535", "2001:db8::1", 65535},
		{"db:1", "db", 1},
		{"db:443", "db", 443},
		{"db:65535", "db", 65535},
		{"postgres:5432", "postgres", 5432},
		{"42.internal:8443", "42.internal", 8443},
		{"peer-2.internal:8443", "peer-2.internal", 8443},
	} {
		host, port, err := endpoint.Target(tc.address)
		if err != nil || host != tc.host || port != tc.port {
			t.Errorf("Target(%q) = (%q, %d, %v), want (%q, %d, nil)", tc.address, host, port, err, tc.host, tc.port)
		}
	}

	for _, address := range []string{
		"", ":8080", "db", "db:", "db:0", "db:65536", "db:08080", "db:http", "db: 80", "db:+443",
		"0.0.0.0:80", "[::]:80", "[::ffff:0.0.0.0]:80", "[::1%lo0]:80", "::1:80",
		"127.0.0.1:080", "[127.0.0.1]:80", "[2001:0db8::1]:80", "224.0.0.1:80", "127.1:80", "127.00.0.1:80", "300.0.0.1:80", "0:80",
		"db:80?sslmode=disable", "https://db:80", "user@db:80", "db,other:80",
		" db:80", "db.:80", "db..internal:80", "*.test:80", "db-:80", "[db]:80", "DB.internal:80",
		strings.Repeat("x", 64) + ":80", strings.Repeat("db.", 84) + "internal:80",
	} {
		if host, port, err := endpoint.Target(address); err == nil || host != "" || port != 0 || (address != "" && strings.Contains(err.Error(), address)) {
			t.Errorf("Target(%q) = (%q, %d, %v), want redacted error", address, host, port, err)
		}
	}
}

func TestValidDNSName(t *testing.T) {
	t.Parallel()

	label63 := strings.Repeat("a", 63)
	name253 := strings.Join([]string{label63, label63, label63, strings.Repeat("b", 61)}, ".")
	if len(name253) != 253 {
		t.Fatalf("len(name253) = %d, want 253", len(name253))
	}
	name254 := strings.Join([]string{label63, label63, label63, strings.Repeat("b", 62)}, ".")

	for _, host := range []string{
		"a",
		"z",
		"az",
		"09.a",
		"a-b.z",
		"0x",
		"0x1.internal",
		"host.0xg",
		"host.0x-1",
		"host.1a",
		label63,
		name253,
	} {
		if !endpoint.ValidDNSName(host) {
			t.Errorf("ValidDNSName(%q) = false, want true", host)
		}
	}

	for _, host := range []string{
		"",
		".",
		".a",
		"a.",
		"a..b",
		"-",
		"-a",
		"a-",
		"a.-b",
		"a.b-",
		"A",
		"a/b",
		"a:b",
		"a`b",
		"a{b",
		"a_b",
		"a\xffb",
		"0",
		"9",
		"123",
		"host.0",
		"host.9",
		"host.42",
		"0x0",
		"0x9",
		"0xa",
		"0xf",
		"host.0x0",
		"host.0x9",
		"host.0xa",
		"host.0xf",
		"host.0xdeadbeef",
		"127.0.0.1",
		strings.Repeat("a", 64),
		name254,
	} {
		if endpoint.ValidDNSName(host) {
			t.Errorf("ValidDNSName(%q) = true, want false", host)
		}
	}
}

func TestValidTargetHost(t *testing.T) {
	t.Parallel()

	for _, host := range []string{
		"127.0.0.1",
		"192.0.2.10",
		"::1",
		"2001:db8::1",
		"localhost",
		"peer-2.internal",
	} {
		if !endpoint.ValidTargetHost(host) {
			t.Errorf("ValidTargetHost(%q) = false, want true", host)
		}
	}

	for _, host := range []string{
		"",
		"0.0.0.0",
		"::",
		"::ffff:127.0.0.1",
		"::1%lo0",
		"2001:0db8::1",
		"224.0.0.1",
		"ff02::1",
		"[::1]",
		"host.0x1",
		"Example.test",
	} {
		if endpoint.ValidTargetHost(host) {
			t.Errorf("ValidTargetHost(%q) = true, want false", host)
		}
	}
}

func TestValidURLHost(t *testing.T) {
	t.Parallel()

	if endpoint.ValidURLHost(nil) {
		t.Error("ValidURLHost(nil) = true, want false")
	}

	for _, raw := range []string{
		"https://127.0.0.1/path",
		"https://192.0.2.10:8443/path",
		"https://[::1]/path",
		"https://[::1]:443/path",
		"https://[2001:db8::1]:8443/path",
		"https://localhost/path",
		"https://auth.example.test/tenant/demo",
		"https://peer-2.internal:8443/path",
	} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		if !endpoint.ValidURLHost(u) {
			t.Errorf("ValidURLHost(%q) = false, want true", raw)
		}
	}

	for _, u := range []*url.URL{
		{Scheme: "https", Host: ""},
		{Scheme: "https", Host: "[0:0::1]"},
		{Scheme: "https", Host: "[2001:0db8::1]"},
		{Scheme: "https", Host: "0.0.0.0"},
		{Scheme: "https", Host: "[::]"},
		{Scheme: "https", Host: "[::ffff:127.0.0.1]"},
		{Scheme: "https", Host: "224.0.0.1"},
		{Scheme: "https", Host: "[ff02::1]"},
		{Scheme: "https", Host: "[::1%lo0]"},
		{Scheme: "https", Host: "[127.0.0.1]"},
		{Scheme: "https", Host: "::1"},
		{Scheme: "https", Host: "[::1]:"},
		{Scheme: "https", Host: "[::1]garbage"},
		{Scheme: "https", Host: "example.test:"},
		{Scheme: "https", Host: "[example.test]"},
		{Scheme: "https", Host: "example.test:0"},
		{Scheme: "https", Host: "example.test:0443"},
		{Scheme: "https", Host: "example.test:65536"},
		{Scheme: "https", Host: "127.00.0.1"},
		{Scheme: "https", Host: "bad_host"},
		{Scheme: "https", Host: "example.test."},
		{Scheme: "https", Host: "Example.test"},
	} {
		if endpoint.ValidURLHost(u) {
			t.Errorf("ValidURLHost(%q) = true, want false", u.Host)
		}
	}
}

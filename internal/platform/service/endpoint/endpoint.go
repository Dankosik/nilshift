// Package endpoint provides Layer 1 canonical network listener, dial target,
// DNS hostname, and URL host validation.
//
// Validation fails closed on zone-scoped IPs, IPv4-mapped IPv6 addresses,
// multicast addresses, zero ports, non-canonical IP/port formatting, uppercase
// or trailing-dot DNS names, and numeric final labels.
package endpoint

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

var (
	dnsLabel     = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	numericLabel = regexp.MustCompile(`^(0x[0-9a-f]+|[0-9]+)$`)
	errTarget    = errors.New("require a DNS name or non-wildcard IP and nonzero port")
)

func allowedIP(ip netip.Addr) bool {
	return ip.Zone() == "" && !ip.Is4In6() && !ip.IsMulticast()
}

// Listener parses address as a canonical explicit IP and nonzero port
// (allowing unspecified wildcard IPs for listening, but rejecting hostnames,
// zone IDs, IPv4-mapped IPv6, multicast IPs, and non-canonical encodings).
func Listener(address string) (netip.AddrPort, error) {
	ap, err := netip.ParseAddrPort(address)
	if err != nil || ap.Port() == 0 || ap.String() != address || !allowedIP(ap.Addr()) {
		return netip.AddrPort{}, errors.New("require an explicit IP and nonzero port")
	}
	return ap, nil
}

// Target parses address as a canonical host:port dial target with a nonzero
// port and a host accepted by ValidTargetHost (rejecting wildcard IPs and
// non-canonical formatting).
func Target(address string) (string, uint16, error) {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil || !ValidTargetHost(host) {
		return "", 0, errTarget
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 || net.JoinHostPort(host, strconv.FormatUint(port, 10)) != address {
		return "", 0, errTarget
	}
	return host, uint16(port), nil
}

// ValidDNSName reports whether host is a canonical lowercase ASCII DNS name of
// at most 253 bytes with valid labels, no trailing dot, and a non-numeric final
// label.
func ValidDNSName(host string) bool {
	if len(host) > 253 {
		return false
	}
	var lastLabel string
	for label := range strings.SplitSeq(host, ".") {
		if !dnsLabel.MatchString(label) {
			return false
		}
		lastLabel = label
	}
	return !numericLabel.MatchString(lastLabel)
}

// ValidTargetHost reports whether host is either a canonical non-unspecified
// allowed IP literal or a valid lowercase DNS name accepted by ValidDNSName.
func ValidTargetHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.String() == host && !ip.IsUnspecified() && allowedIP(ip)
	}
	return ValidDNSName(host)
}

// ValidURLHost reports whether u is non-nil and u.Host uses a canonical host
// (bracketed for IPv6, and with a nonzero canonical port if present) accepted
// by Target or ValidTargetHost.
func ValidURLHost(u *url.URL) bool {
	if u == nil {
		return false
	}
	if u.Port() != "" {
		_, _, err := Target(u.Host)
		return err == nil
	}
	host := u.Hostname()
	if !ValidTargetHost(host) {
		return false
	}
	if strings.Contains(host, ":") {
		return u.Host == "["+host+"]"
	}
	return u.Host == host
}

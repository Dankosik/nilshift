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

func Listener(address string) (netip.AddrPort, error) {
	ap, err := netip.ParseAddrPort(address)
	if err != nil || ap.Port() == 0 || ap.String() != address || !allowedIP(ap.Addr()) {
		return netip.AddrPort{}, errors.New("require an explicit IP and nonzero port")
	}
	return ap, nil
}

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

func SameTarget(listen netip.AddrPort, host string, port uint16) bool {
	if !listen.IsValid() || port != listen.Port() {
		return false
	}
	addr := listen.Addr()
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip == addr || addr.IsUnspecified() && ip.IsLoopback()
	}
	return host == "localhost" && (addr.IsUnspecified() || addr.IsLoopback())
}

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

func ValidTargetHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.String() == host && !ip.IsUnspecified() && allowedIP(ip)
	}
	return ValidDNSName(host)
}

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

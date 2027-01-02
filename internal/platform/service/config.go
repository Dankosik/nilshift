// Package service provides Layer 1 service configuration loading, server and
// peer bounds validation, CLI signal entry points, redacted listener error
// categories, and runtime startup logging.
//
// Configuration files are decoded strictly from regular YAML mappings without
// unknown, duplicate, merge, or non-string keys, and all validation errors
// classify cleanly via configerr. This package uses only the OpenTelemetry API
// indirectly through correlation logging and never imports the OTel SDK.
package service

import (
	"math"
	"net/netip"
	"time"

	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
)

const (
	minTimeoutMillis      = 100
	minPeerTimeoutMillis  = 25
	maxLocalTimeoutMillis = 2000
	shutdownReserveMillis = 2000
	minMaxBytes           = 256
	maxRequestBytes       = 1 << 20
	minConcurrent         = 1
	maxConcurrent         = 1024
	maxDurationMillis     = math.MaxInt64 / int64(time.Millisecond)
)

var (
	errServer = configerr.New("server")
	errPeer   = configerr.New("peer")
)

// LocalConfig configures a loopback-only local HTTP or RPC server.
// All fields are required; the zero value fails Validate.
type LocalConfig struct {
	// Profile must be "local".
	Profile string `yaml:"Profile"`
	// ListenOn must be a canonical 127.0.0.1:<port> address with a nonzero port.
	ListenOn string `yaml:"ListenOn"`
	// TimeoutMillis is the per-request timeout in milliseconds, in [100, 2000].
	TimeoutMillis int64 `yaml:"TimeoutMillis"`
	// MaxBytes is the maximum request payload size in bytes, in [256, 1<<20].
	MaxBytes int64 `yaml:"MaxBytes"`
	// MaxConcurrent is the maximum number of in-flight requests, in [1, 1024].
	MaxConcurrent int `yaml:"MaxConcurrent"`
}

// Server configures a server listener, request bounds, concurrency admission,
// and graceful shutdown wait. All fields are required; the zero value fails
// Validate.
type Server struct {
	// ListenOn is a canonical explicit IP and nonzero port (validated by endpoint.Listener).
	ListenOn string `yaml:"ListenOn"`
	// TimeoutMillis is the per-request timeout in milliseconds; must be at least
	// 100 and leave at least 2000 ms below ShutdownWaitMillis.
	TimeoutMillis int64 `yaml:"TimeoutMillis"`
	// MaxBytes is the maximum request payload size in bytes, in [256, 1<<20].
	MaxBytes int64 `yaml:"MaxBytes"`
	// MaxConcurrent is the maximum number of in-flight requests, in [1, 1024].
	MaxConcurrent int `yaml:"MaxConcurrent"`
	// ShutdownWaitMillis is the graceful drain budget in milliseconds; must be
	// at least 2000 and representable as time.Duration.
	ShutdownWaitMillis int64 `yaml:"ShutdownWaitMillis"`
}

// Server converts c into a Server with ShutdownWaitMillis fixed at 4000 ms
// (the 2000 ms local request cap plus a 2000 ms shutdown reserve).
func (c LocalConfig) Server() Server {
	return Server{
		ListenOn:           c.ListenOn,
		TimeoutMillis:      c.TimeoutMillis,
		MaxBytes:           c.MaxBytes,
		MaxConcurrent:      c.MaxConcurrent,
		ShutdownWaitMillis: maxLocalTimeoutMillis + shutdownReserveMillis,
	}
}

// Caller projects the listener, timeout, and payload limit of c for validating
// outbound Peer configurations.
func (c Server) Caller() Caller {
	return Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
}

// Peer configures an outbound peer target and its per-call timeout.
type Peer struct {
	// Target is the peer host:port address.
	Target string `yaml:"Target"`
	// TimeoutMillis is the outbound call timeout in milliseconds; must be at
	// least 25 and leave at least budget.CallerReserve below the caller timeout.
	TimeoutMillis int64 `yaml:"TimeoutMillis"`
}

// Caller carries the calling server's listener address, request timeout (in
// milliseconds), and payload limit (in bytes) when validating Peer configs.
type Caller struct {
	ListenOn      string
	TimeoutMillis int64
	MaxBytes      int64
}

var localAddress = netip.AddrFrom4([4]byte{127, 0, 0, 1})

// Validate checks that c uses Profile "local", binds exclusively to 127.0.0.1,
// and satisfies all local timeout, payload, and concurrency bounds. Returned
// errors wrap configerr.ErrInvalid.
func (c LocalConfig) Validate() error {
	if c.TimeoutMillis > maxLocalTimeoutMillis {
		return errServer.Field("TimeoutMillis", configerr.OutOfRange)
	}
	listen, err := c.Server().validate()
	if err != nil {
		return err
	}
	if c.Profile != "local" {
		return errServer.Field("Profile", configerr.Invalid)
	}
	if listen.Addr() != localAddress {
		return errServer.Field("ListenOn", configerr.Invalid)
	}
	return nil
}

// Validate checks that c has a valid explicit IP listener, concurrency limit,
// payload bound, and a ShutdownWaitMillis at least 2000 ms above TimeoutMillis.
// Returned errors wrap configerr.ErrInvalid.
func (c Server) Validate() error {
	_, err := c.validate()
	return err
}

func (c Server) validate() (netip.AddrPort, error) {
	if c.ShutdownWaitMillis < shutdownReserveMillis || c.ShutdownWaitMillis > maxDurationMillis {
		return netip.AddrPort{}, errServer.Field("ShutdownWaitMillis", configerr.OutOfRange)
	}
	listen, err := c.Caller().validate(c.ShutdownWaitMillis-shutdownReserveMillis, configerr.Conflict)
	if err != nil {
		return netip.AddrPort{}, err
	}
	if c.MaxConcurrent < minConcurrent || c.MaxConcurrent > maxConcurrent {
		return netip.AddrPort{}, errServer.Field("MaxConcurrent", configerr.OutOfRange)
	}
	return listen, nil
}

// ValidateMaxBytes validates that maxBytes is within [256, 1<<20], returning a
// configerr.ErrInvalid-wrapped field error otherwise.
func ValidateMaxBytes(maxBytes int64) error {
	if maxBytes < minMaxBytes || maxBytes > maxRequestBytes {
		return errServer.Field("MaxBytes", configerr.OutOfRange)
	}
	return nil
}

func (c Caller) validate(maxTimeoutMillis int64, timeoutReason configerr.Reason) (netip.AddrPort, error) {
	if c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > maxTimeoutMillis {
		return netip.AddrPort{}, errServer.Field("TimeoutMillis", timeoutReason)
	}
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, errServer.Field("ListenOn", configerr.Invalid)
	}
	return listen, ValidateMaxBytes(c.MaxBytes)
}

// Validate checks c and verifies that p targets a distinct 127.0.0.1:<port>
// listener with TimeoutMillis leaving at least budget.CallerReserve inside
// c.TimeoutMillis.
func (p Peer) Validate(c LocalConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

// ValidateLocalCaller validates c as a loopback-only caller (timeout up to
// 2000 ms) and verifies that p targets a distinct 127.0.0.1:<port> listener
// within c's timeout budget.
func (p Peer) ValidateLocalCaller(c Caller) error {
	listen, err := c.validate(maxLocalTimeoutMillis, configerr.OutOfRange)
	if err != nil {
		return err
	}
	if listen.Addr() != localAddress {
		return errServer.Field("ListenOn", configerr.Invalid)
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

func (p Peer) validateLocalTarget(listenOn string, timeoutMillis int64) error {
	target, err := endpoint.Listener(p.Target)
	if err != nil || target.Addr() != localAddress || p.Target == listenOn {
		return errPeer.Field("Target", configerr.Conflict)
	}
	return p.validateTimeout(timeoutMillis)
}

// ValidateTarget checks that p.Target is a valid non-wildcard host:port target
// and that p.TimeoutMillis is at least 25 ms and representable as time.Duration.
// Returned errors wrap configerr.ErrInvalid under component "peer".
func (p Peer) ValidateTarget() error {
	if _, _, err := p.parseTarget(); err != nil {
		return err
	}
	return p.validateTimeoutBounds(maxDurationMillis)
}

func (p Peer) parseTarget() (string, uint16, error) {
	host, port, err := endpoint.Target(p.Target)
	if err != nil {
		return "", 0, errPeer.Field("Target", configerr.Invalid)
	}
	return host, port, nil
}

// ValidateCaller validates c and checks that p.Target is a valid non-wildcard
// target host:port that does not alias c.ListenOn (including localhost and
// unspecified-address collisions on the same port) and leaves at least
// budget.CallerReserve inside c.TimeoutMillis.
func (p Peer) ValidateCaller(c Caller) error {
	listen, err := c.validate(maxDurationMillis-shutdownReserveMillis, configerr.OutOfRange)
	if err != nil {
		return err
	}
	host, port, err := p.parseTarget()
	if err != nil {
		return err
	}
	if conflictsWithListener(listen, host, port) {
		return errPeer.Field("Target", configerr.Conflict)
	}
	return p.validateTimeout(c.TimeoutMillis)
}

func conflictsWithListener(listen netip.AddrPort, host string, port uint16) bool {
	if port != listen.Port() {
		return false
	}
	addr := listen.Addr()
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip == addr || addr.IsUnspecified() && ip.IsLoopback()
	}
	return host == "localhost" && (addr.IsUnspecified() || addr.IsLoopback())
}

func (p Peer) validateTimeout(callerMillis int64) error {
	return p.validateTimeoutBounds(callerMillis - budget.CallerReserve.Milliseconds())
}

func (p Peer) validateTimeoutBounds(maxMillis int64) error {
	if p.TimeoutMillis < minPeerTimeoutMillis || p.TimeoutMillis > maxMillis {
		return errPeer.Field("TimeoutMillis", configerr.OutOfRange)
	}
	return nil
}

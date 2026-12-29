package service

import (
	"math"
	"net/netip"
	"time"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	minTimeoutMillis      = 100
	maxLocalTimeoutMillis = 2000
	shutdownReserveMillis = 2000
	maxDurationMillis     = math.MaxInt64 / int64(time.Millisecond)
)

var (
	errServer = configerr.New("server")
	errPeer   = configerr.New("peer")
)

type LocalConfig struct {
	Profile       string `yaml:"Profile"`
	ListenOn      string `yaml:"ListenOn"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
	MaxBytes      int64  `yaml:"MaxBytes"`
	MaxConcurrent int    `yaml:"MaxConcurrent"`
}

type Server struct {
	ListenOn           string `yaml:"ListenOn"`
	TimeoutMillis      int64  `yaml:"TimeoutMillis"`
	MaxBytes           int64  `yaml:"MaxBytes"`
	MaxConcurrent      int    `yaml:"MaxConcurrent"`
	ShutdownWaitMillis int64  `yaml:"ShutdownWaitMillis"`
}

func (c LocalConfig) Server() Server {
	return Server{
		ListenOn:           c.ListenOn,
		TimeoutMillis:      c.TimeoutMillis,
		MaxBytes:           c.MaxBytes,
		MaxConcurrent:      c.MaxConcurrent,
		ShutdownWaitMillis: maxLocalTimeoutMillis + shutdownReserveMillis,
	}
}

func (c Server) Caller() Caller {
	return Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
}

type Peer struct {
	Target        string `yaml:"Target"`
	TimeoutMillis int64  `yaml:"TimeoutMillis"`
}

type Caller struct {
	ListenOn      string
	TimeoutMillis int64
	MaxBytes      int64
}

var localAddress = netip.AddrFrom4([4]byte{127, 0, 0, 1})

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
	if c.MaxConcurrent < 1 || c.MaxConcurrent > 1024 {
		return netip.AddrPort{}, errServer.Field("MaxConcurrent", configerr.OutOfRange)
	}
	return listen, nil
}

func ValidateMaxBytes(maxBytes int64) error {
	if maxBytes < 256 || maxBytes > 1<<20 {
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

func (p Peer) Validate(c LocalConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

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

func (p Peer) ValidateCaller(c Caller) error {
	listen, err := c.validate(maxDurationMillis-shutdownReserveMillis, configerr.OutOfRange)
	if err != nil {
		return err
	}
	host, port, err := endpoint.Target(p.Target)
	if err != nil {
		return errPeer.Field("Target", configerr.Invalid)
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
	if p.TimeoutMillis < 25 || p.TimeoutMillis > callerMillis-budget.CallerReserve.Milliseconds() {
		return errPeer.Field("TimeoutMillis", configerr.OutOfRange)
	}
	return nil
}

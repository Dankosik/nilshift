package service

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"
	"time"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	minTimeoutMillis      = 100
	maxLocalTimeoutMillis = 2000
	shutdownReserve       = 2 * time.Second
	maxDurationMillis     = math.MaxInt64 / int64(time.Millisecond)
)

var (
	errServer = configerr.New("server")
	errPeer   = configerr.New("peer")
)

func ParseConfigFlag(name, defaultFile string, args []string) (string, error) {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultFile
	var count int
	flags.Func("f", "configuration file", func(value string) error {
		count++
		file = value
		return nil
	})
	if err := ParseFlags(flags, args); err != nil {
		return "", err
	}
	if count > 1 {
		return "", errConfigInput.Field("-f", configerr.Conflict)
	}
	if strings.TrimSpace(file) == "" {
		return "", errConfigInput.Field("-f", configerr.Required)
	}
	return file, nil
}

func ParseFlags(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return errConfigInput.WithReason("invalid_flags")
	}
	return nil
}

func LocalStartupReason(err, listenErr error) string {
	if errors.Is(err, listenErr) {
		return "listen_failed"
	}
	if reason, ok := configerr.Diagnostic(err); ok {
		return reason
	}
	return "startup or shutdown failed"
}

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
		ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis,
		MaxBytes: c.MaxBytes, MaxConcurrent: c.MaxConcurrent,
		ShutdownWaitMillis: 4000,
	}
}

func (s Server) Caller() Caller {
	return Caller{ListenOn: s.ListenOn, TimeoutMillis: s.TimeoutMillis, MaxBytes: s.MaxBytes}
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
	if err := checkLocalTimeoutCeiling(c.TimeoutMillis); err != nil {
		return err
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

func checkLocalTimeoutCeiling(ms int64) error {
	if ms > maxLocalTimeoutMillis {
		return fmt.Errorf("TimeoutMillis must be %d..%d: %w", minTimeoutMillis, maxLocalTimeoutMillis, errServer.Field("TimeoutMillis", configerr.OutOfRange))
	}
	return nil
}

func (c Server) Validate() error {
	_, err := c.validate()
	return err
}

func (c Server) validate() (netip.AddrPort, error) {
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, errServer.Field("ListenOn", configerr.Invalid)
	}
	switch {
	case c.ShutdownWaitMillis < shutdownReserve.Milliseconds() || c.ShutdownWaitMillis > maxDurationMillis:
		return netip.AddrPort{}, fmt.Errorf("invalid ShutdownWaitMillis duration: %w", errServer.Field("ShutdownWaitMillis", configerr.OutOfRange))
	case c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > c.ShutdownWaitMillis-shutdownReserve.Milliseconds():
		return netip.AddrPort{}, fmt.Errorf("require TimeoutMillis >= 100 and ShutdownWaitMillis >= TimeoutMillis + 2000: %w", errServer.Field("TimeoutMillis", configerr.Conflict))
	}
	if err := ValidateMaxBytes(c.MaxBytes); err != nil {
		return netip.AddrPort{}, err
	}
	if c.MaxConcurrent < 1 || c.MaxConcurrent > 1024 {
		return netip.AddrPort{}, fmt.Errorf("MaxConcurrent must be 1..1024: %w", errServer.Field("MaxConcurrent", configerr.OutOfRange))
	}
	return listen, nil
}

func ValidateMaxBytes(maxBytes int64) error {
	if maxBytes < 256 || maxBytes > 1<<20 {
		return fmt.Errorf("MaxBytes must be 256..1048576: %w", errServer.Field("MaxBytes", configerr.OutOfRange))
	}
	return nil
}

func (c Caller) validate() (netip.AddrPort, error) {
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, errServer.Field("ListenOn", configerr.Invalid)
	}
	if c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > maxDurationMillis-shutdownReserve.Milliseconds() {
		return netip.AddrPort{}, fmt.Errorf("invalid caller TimeoutMillis duration: %w", errServer.Field("TimeoutMillis", configerr.OutOfRange))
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
	if err := checkLocalTimeoutCeiling(c.TimeoutMillis); err != nil {
		return err
	}
	listen, err := c.validate()
	if err != nil {
		return err
	}
	if listen.Addr() != localAddress {
		return fmt.Errorf("require 127.0.0.1:port: %w", errServer.Field("ListenOn", configerr.Invalid))
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

func (p Peer) validateLocalTarget(listenOn string, timeoutMillis int64) error {
	target, err := endpoint.Listener(p.Target)
	if err != nil || target.Addr() != localAddress || p.Target == listenOn {
		return fmt.Errorf("peer must use a distinct 127.0.0.1:port: %w", errPeer.Field("Target", configerr.Conflict))
	}
	return p.validateTimeout(timeoutMillis)
}

func (p Peer) ValidateServer(c Server) error {
	listen, err := c.validate()
	if err != nil {
		return err
	}
	return p.validateTarget(listen, c.TimeoutMillis)
}

func (p Peer) ValidateCaller(c Caller) error {
	listen, err := c.validate()
	if err != nil {
		return err
	}
	return p.validateTarget(listen, c.TimeoutMillis)
}

func (p Peer) validateTarget(listen netip.AddrPort, timeoutMillis int64) error {
	host, port, err := endpoint.Target(p.Target)
	if err != nil {
		return errPeer.Field("Target", configerr.Invalid)
	}
	if endpoint.SameTarget(listen, host, port) {
		return fmt.Errorf("peer must use a distinct address: %w", errPeer.Field("Target", configerr.Conflict))
	}
	return p.validateTimeout(timeoutMillis)
}

func (p Peer) validateTimeout(callerMillis int64) error {
	if p.TimeoutMillis < 25 || p.TimeoutMillis > callerMillis-budget.CallerReserve.Milliseconds() {
		return fmt.Errorf("peer requires at least 25ms and a 50ms caller reserve: %w", errPeer.Field("TimeoutMillis", configerr.OutOfRange))
	}
	return nil
}

package service

import (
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
	errConfigFlag = configFile.Field("-f", configerr.Invalid)
	serverConfig  = configerr.New("server")
	peerConfig    = configerr.New("peer")
)

func ParseConfigFlag(name, defaultFile string, args []string) (string, error) {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultFile
	var sawFile bool
	flags.Func("f", "configuration file", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return errConfigFlag
		}
		sawFile = true
		file = value
		return nil
	})
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		return "", errConfigFlag
	}
	return file, nil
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
		return fmt.Errorf("TimeoutMillis must be 100..2000: %w", serverConfig.Field("TimeoutMillis", configerr.OutOfRange))
	}
	listen, err := c.Server().validate()
	if err != nil {
		return err
	}
	if c.Profile != "local" {
		return serverConfig.Field("Profile", configerr.Invalid)
	}
	if listen.Addr() != localAddress {
		return serverConfig.Field("ListenOn", configerr.Invalid)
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
		return netip.AddrPort{}, serverConfig.Field("ListenOn", configerr.Invalid)
	}
	switch {
	case c.ShutdownWaitMillis < shutdownReserve.Milliseconds() || c.ShutdownWaitMillis > maxDurationMillis:
		return netip.AddrPort{}, fmt.Errorf("invalid ShutdownWaitMillis duration: %w", serverConfig.Field("ShutdownWaitMillis", configerr.OutOfRange))
	case c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > c.ShutdownWaitMillis-shutdownReserve.Milliseconds():
		return netip.AddrPort{}, fmt.Errorf("require TimeoutMillis >= 100 and ShutdownWaitMillis >= TimeoutMillis + 2000: %w", serverConfig.Field("TimeoutMillis", configerr.Conflict))
	}
	if err := ValidateMaxBytes(c.MaxBytes); err != nil {
		return netip.AddrPort{}, err
	}
	if c.MaxConcurrent < 1 || c.MaxConcurrent > 1024 {
		return netip.AddrPort{}, fmt.Errorf("MaxConcurrent must be 1..1024: %w", serverConfig.Field("MaxConcurrent", configerr.OutOfRange))
	}
	return listen, nil
}

func ValidateMaxBytes(maxBytes int64) error {
	if maxBytes < 256 || maxBytes > 1<<20 {
		return fmt.Errorf("MaxBytes must be 256..1048576: %w", serverConfig.Field("MaxBytes", configerr.OutOfRange))
	}
	return nil
}

func (c Caller) validate() (netip.AddrPort, error) {
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, serverConfig.Field("ListenOn", configerr.Invalid)
	}
	if c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > maxDurationMillis-shutdownReserve.Milliseconds() {
		return netip.AddrPort{}, fmt.Errorf("invalid caller TimeoutMillis duration: %w", serverConfig.Field("TimeoutMillis", configerr.OutOfRange))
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
	if c.TimeoutMillis > maxLocalTimeoutMillis {
		return fmt.Errorf("TimeoutMillis must be 100..2000: %w", serverConfig.Field("TimeoutMillis", configerr.OutOfRange))
	}
	listen, err := c.validate()
	if err != nil {
		return err
	}
	if listen.Addr() != localAddress {
		return fmt.Errorf("require 127.0.0.1:port: %w", serverConfig.Field("ListenOn", configerr.Invalid))
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

func (p Peer) validateLocalTarget(listenOn string, timeoutMillis int64) error {
	target, err := endpoint.Listener(p.Target)
	if err != nil || target.Addr() != localAddress || p.Target == listenOn {
		return fmt.Errorf("peer must use a distinct 127.0.0.1:port: %w", peerConfig.Field("Target", configerr.Conflict))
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
		return peerConfig.Field("Target", configerr.Invalid)
	}
	if endpoint.SameTarget(listen, host, port) {
		return fmt.Errorf("peer must use a distinct address: %w", peerConfig.Field("Target", configerr.Conflict))
	}
	return p.validateTimeout(timeoutMillis)
}

func (p Peer) validateTimeout(callerMillis int64) error {
	if p.TimeoutMillis < 25 || p.TimeoutMillis > callerMillis-budget.CallerReserve.Milliseconds() {
		return fmt.Errorf("peer requires at least 25ms and a 50ms caller reserve: %w", peerConfig.Field("TimeoutMillis", configerr.OutOfRange))
	}
	return nil
}

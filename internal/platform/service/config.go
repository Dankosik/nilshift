package service

import (
	"errors"
	"flag"
	"io"
	"math"
	"net/netip"
	"strings"
	"time"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/correlation"
)

const (
	CallerReserve         = correlation.CallerReserve
	minTimeoutMillis      = 100
	maxLocalTimeoutMillis = 2000
	shutdownReserve       = 2 * time.Second
	maxDurationMillis     = math.MaxInt64 / int64(time.Millisecond)
)

var errConfigFlag = errors.New("invalid configuration flag")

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
		return errors.New("TimeoutMillis must be 100..2000")
	}
	listen, err := c.Server().validate()
	if err != nil {
		return err
	}
	if c.Profile != "local" || listen.Addr() != localAddress {
		return errors.New("require local profile and 127.0.0.1:port")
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
		return netip.AddrPort{}, err
	}
	switch {
	case c.ShutdownWaitMillis < shutdownReserve.Milliseconds() || c.ShutdownWaitMillis > maxDurationMillis:
		return netip.AddrPort{}, errors.New("invalid ShutdownWaitMillis duration")
	case c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > c.ShutdownWaitMillis-shutdownReserve.Milliseconds():
		return netip.AddrPort{}, errors.New("require TimeoutMillis >= 100 and ShutdownWaitMillis >= TimeoutMillis + 2000")
	}
	if err := ValidateMaxBytes(c.MaxBytes); err != nil {
		return netip.AddrPort{}, err
	}
	if c.MaxConcurrent < 1 || c.MaxConcurrent > 1024 {
		return netip.AddrPort{}, errors.New("MaxConcurrent must be 1..1024")
	}
	return listen, nil
}

func ValidateMaxBytes(maxBytes int64) error {
	if maxBytes < 256 || maxBytes > 1<<20 {
		return errors.New("MaxBytes must be 256..1048576")
	}
	return nil
}

func (c Caller) validate() (netip.AddrPort, error) {
	listen, err := endpoint.Listener(c.ListenOn)
	if err != nil {
		return netip.AddrPort{}, err
	}
	if c.TimeoutMillis < minTimeoutMillis || c.TimeoutMillis > maxDurationMillis-shutdownReserve.Milliseconds() {
		return netip.AddrPort{}, errors.New("invalid caller TimeoutMillis duration")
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
		return errors.New("TimeoutMillis must be 100..2000")
	}
	listen, err := c.validate()
	if err != nil {
		return err
	}
	if listen.Addr() != localAddress {
		return errors.New("require 127.0.0.1:port")
	}
	return p.validateLocalTarget(c.ListenOn, c.TimeoutMillis)
}

func (p Peer) validateLocalTarget(listenOn string, timeoutMillis int64) error {
	target, err := endpoint.Listener(p.Target)
	if err != nil || target.Addr() != localAddress || p.Target == listenOn {
		return errors.New("peer must use a distinct 127.0.0.1:port")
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
		return err
	}
	if endpoint.SameTarget(listen, host, port) {
		return errors.New("peer must use a distinct address")
	}
	return p.validateTimeout(timeoutMillis)
}

func (p Peer) validateTimeout(callerMillis int64) error {
	if p.TimeoutMillis < 25 || p.TimeoutMillis > callerMillis-CallerReserve.Milliseconds() {
		return errors.New("peer requires at least 25ms and a 50ms caller reserve")
	}
	return nil
}

package telemetry

import (
	"crypto/x509"
	"fmt"
	"math"
	"regexp"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/tlsroots"
)

const (
	defaultExportInterval   = 15 * time.Second
	minExportIntervalMillis = 100
	maxExportIntervalMillis = 60_000
	maxServiceNameLen       = 64
)

// ErrConfig is the component configuration error root for telemetry settings.
var ErrConfig = configerr.New("telemetry")

// Config configures optional OTLP/HTTPS telemetry export.
// The zero value is valid and disables network export.
type Config struct {
	// Enabled turns on OTLP/HTTPS trace and metric export. When false, all
	// remaining fields are ignored.
	Enabled bool `yaml:"Enabled"`
	// Endpoint is the canonical host:port HTTPS collector target.
	Endpoint string `yaml:"Endpoint"`
	// CAFile is the path to an explicit PEM CA bundle file. tlsroots.System is
	// rejected.
	CAFile string `yaml:"CAFile"`
	// SampleRatio is the parent-based trace ID sampling ratio in (0, 1].
	SampleRatio float64 `yaml:"SampleRatio"`
	// ExportIntervalMillis is the periodic metric export interval in
	// milliseconds. Zero selects the 15 s default; non-zero values must be in
	// [100, 60000].
	ExportIntervalMillis int64 `yaml:"ExportIntervalMillis"`
}

// Validate checks c's settings and, when Enabled, reads and parses CAFile.
// Returned errors match configerr.ErrInvalid.
func (c Config) Validate() error {
	_, err := c.validateAndLoadRoots()
	return err
}

// ValidateSettings checks c's field syntax and bounds without reading CAFile
// from disk. Returns nil when Enabled is false.
func (c Config) ValidateSettings() error {
	if !c.Enabled {
		return nil
	}
	if _, _, err := endpoint.Target(c.Endpoint); err != nil {
		return ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	if c.CAFile == "" {
		return ErrConfig.Field("CAFile", configerr.Invalid)
	}
	if c.CAFile == tlsroots.System {
		return fmt.Errorf("explicit trust roots required: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	if math.IsNaN(c.SampleRatio) || c.SampleRatio <= 0 || c.SampleRatio > 1 {
		return fmt.Errorf("must be in (0, 1]: %w", ErrConfig.Field("SampleRatio", configerr.OutOfRange))
	}
	if c.ExportIntervalMillis != 0 && (c.ExportIntervalMillis < minExportIntervalMillis || c.ExportIntervalMillis > maxExportIntervalMillis) {
		return fmt.Errorf("must be 0 or %d..%d: %w", minExportIntervalMillis, maxExportIntervalMillis, ErrConfig.Field("ExportIntervalMillis", configerr.OutOfRange))
	}
	return nil
}

func (c Config) validateAndLoadRoots() (*x509.CertPool, error) {
	if err := c.ValidateSettings(); err != nil || !c.Enabled {
		return nil, err
	}
	roots, err := tlsroots.LoadFile(c.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	return roots, nil
}

func (c Config) exportInterval() time.Duration {
	if c.ExportIntervalMillis > 0 {
		return time.Duration(c.ExportIntervalMillis) * time.Millisecond
	}
	return defaultExportInterval
}

var serviceNamePattern = regexp.MustCompile(`^[a-z0-9_-]+$`)

// ValidServiceName reports whether name is 1 to 64 ASCII characters matching
// ^[a-z0-9_-]+$.
func ValidServiceName(name string) bool {
	return len(name) <= maxServiceNameLen && serviceNamePattern.MatchString(name)
}

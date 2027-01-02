package browserapi

import (
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/web/pgapi"
)

// IdentityConfig configures OIDC discovery, browser session settings, and
// secret/cookie-key file paths for a browserapi service.
type IdentityConfig struct {
	// TrustSource configures the OIDC issuer and trust roots.
	identity.TrustSource `yaml:",inline"`
	// SessionSettings configures OAuth client, callback URL, cookie, and TTL policy.
	browser.SessionSettings `yaml:",inline"`
	// ClientSecretFile is the path to the single-line OAuth client secret file.
	ClientSecretFile string `yaml:"ClientSecretFile"`
	// CookieKeyFile is the path to the primary cookie encryption key file
	// (must be exactly browser.CookieKeyBytes bytes).
	CookieKeyFile string `yaml:"CookieKeyFile"`
	// PreviousCookieKeyFiles lists optional older cookie encryption key files
	// accepted during key rotation (each must be browser.CookieKeyBytes bytes).
	PreviousCookieKeyFiles []string `yaml:"PreviousCookieKeyFiles"`
}

// Validate checks TrustSource and SessionSettings syntax and invariants
// without reading secret or key files from disk.
func (i IdentityConfig) Validate() error {
	if err := i.TrustSource.Validate(); err != nil {
		return err
	}
	return i.SessionSettings.Validate()
}

func (i IdentityConfig) loadBrowserConfig() (browser.Config, error) {
	secret, err := secretfile.Read(i.ClientSecretFile)
	if err != nil {
		return browser.Config{}, identity.ErrConfig.File("ClientSecretFile", err, secretfile.ErrInvalid)
	}
	key, err := readCookieKey(i.CookieKeyFile)
	if err != nil {
		return browser.Config{}, identity.ErrConfig.File("CookieKeyFile", err, configerr.ErrInvalid)
	}
	cfg := browser.Config{
		SessionSettings: i.SessionSettings,
		ClientSecret:    secret,
		CookieKey:       key,
	}
	if len(i.PreviousCookieKeyFiles) != 0 {
		cfg.PreviousCookieKeys = make([][]byte, 0, len(i.PreviousCookieKeyFiles))
		for _, path := range i.PreviousCookieKeyFiles {
			previous, err := readCookieKey(path)
			if err != nil {
				return browser.Config{}, identity.ErrConfig.File("PreviousCookieKeyFiles", err, configerr.ErrInvalid)
			}
			cfg.PreviousCookieKeys = append(cfg.PreviousCookieKeys, previous)
		}
	}
	if err := cfg.Validate(); err != nil {
		return browser.Config{}, err
	}
	return cfg, nil
}

func readCookieKey(path string) ([]byte, error) {
	key, err := regfile.Read(path, browser.CookieKeyBytes)
	if err == nil && len(key) != browser.CookieKeyBytes {
		return nil, configerr.ErrInvalid
	}
	return key, err
}

// Config is the base YAML configuration for a browser-session HTTPS
// application. Embed Config in product configuration structs to satisfy
// Settings.
type Config struct {
	// Config supplies HTTP server, TLS, PostgreSQL, and optional telemetry settings.
	pgapi.Config `yaml:",inline"`
	// Identity configures browser OIDC login, sessions, and secret file paths.
	Identity IdentityConfig `yaml:"Identity"`
}

// Settings constrains configuration types accepted by Main and Run.
// Embed Config in a product configuration struct to satisfy Settings.
type Settings interface {
	base() Config
}

func (c Config) base() Config { return c }

// Validate checks HTTPS server shutdown bounds, optional Telemetry settings
// syntax, and Identity settings without reading secret, key, TLS, or CA files
// from disk.
func (c Config) Validate() error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	return c.Identity.Validate()
}

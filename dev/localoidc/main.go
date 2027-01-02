// Package main runs a fail-closed loopback-only TLS 1.3 OIDC discovery and JWKS
// issuer for local workstation development.
package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlskeypair"
)

const (
	defaultListen   = "127.0.0.1:9443"
	defaultCertFile = "deploy/dev/.local/certs/server.crt"
	defaultKeyFile  = "deploy/dev/.local/certs/server.key"
	defaultAudience = "invitations"
	defaultClientID = "invitations-local"
	defaultSubject  = "alice"
	defaultScope    = "invitations.get invitations.create"
	defaultTTL      = 8 * time.Hour
	maxTTL          = 24 * time.Hour
	jwksPath        = "/jwks.json"
)

type config struct {
	listen    string
	certFile  string
	keyFile   string
	issuer    string
	audience  string
	clientID  string
	subject   string
	scope     string
	tokenFile string
	ttl       time.Duration
}

type discoveryDocument struct {
	Issuer                           string   `json:"issuer"`
	JWKSURI                          string   `json:"jwks_uri"`
	IDTokenSigningAlgValuesSupported []string `json:"id_token_signing_alg_values_supported"`
}

type accessTokenClaims struct {
	Issuer   string `json:"iss"`
	Audience string `json:"aud"`
	ClientID string `json:"client_id"`
	Subject  string `json:"sub"`
	TokenID  string `json:"jti"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
	Scope    string `json:"scope,omitzero"`
}

type issuerServer struct {
	cfg           config
	discoveryPath string
	discoveryURL  string
	jwksURL       string
	discoveryJSON []byte
	jwksJSON      []byte
	token         string
	expiresAt     time.Time
	tlsConfig     *tls.Config
	handler       http.Handler
}

type runningIssuer struct {
	issuer   *issuerServer
	server   *http.Server
	listener net.Listener
	serveErr chan error
}

func main() {
	if err := runMain(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "localoidc:", err)
		os.Exit(1)
	}
}

func runMain(argv []string, stdout, stderr io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, argv, stdout, stderr)
}

func run(ctx context.Context, argv []string, stdout, stderr io.Writer) error {
	cfg, err := parseArgs(argv)
	if err != nil {
		return err
	}
	srv, err := start(ctx, cfg, nil, stdout, stderr)
	if err != nil {
		return err
	}
	return srv.wait(ctx)
}

func parseArgs(argv []string) (config, error) {
	flags := flag.NewFlagSet("localoidc", flag.ContinueOnError)
	flags.SetOutput(io.Discard)

	cfg := config{
		listen:   defaultListen,
		certFile: defaultCertFile,
		keyFile:  defaultKeyFile,
		audience: defaultAudience,
		clientID: defaultClientID,
		subject:  defaultSubject,
		scope:    defaultScope,
		ttl:      defaultTTL,
	}
	flags.StringVar(&cfg.listen, "listen", cfg.listen, "loopback listen address (127.0.0.1:<port> or [::1]:<port>)")
	flags.StringVar(&cfg.certFile, "cert", cfg.certFile, "PEM TLS server certificate file")
	flags.StringVar(&cfg.keyFile, "key", cfg.keyFile, "PEM TLS server private key file")
	flags.StringVar(&cfg.issuer, "issuer", "", "canonical loopback HTTPS issuer URL (defaults to https://<listen>/realms/local)")
	flags.StringVar(&cfg.audience, "audience", cfg.audience, "RFC 9068 single aud claim")
	flags.StringVar(&cfg.clientID, "client-id", cfg.clientID, "RFC 9068 client_id claim")
	flags.StringVar(&cfg.subject, "subject", cfg.subject, "JWT sub claim")
	flags.StringVar(&cfg.scope, "scope", cfg.scope, "space-delimited RFC 6749 scopes")
	flags.StringVar(&cfg.tokenFile, "token-file", "", "optional path to write the minted Bearer token with mode 0600")
	flags.DurationVar(&cfg.ttl, "ttl", cfg.ttl, "minted access token lifetime (<= 24h)")

	if err := flags.Parse(argv); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := cfg.validate(); err != nil {
		return config{}, err
	}
	return cfg, nil
}

func (c *config) validate() error {
	listenAddr, err := parseLoopbackListen(c.listen)
	if err != nil {
		return err
	}
	if c.issuer == "" {
		c.issuer = "https://" + listenAddr.String() + "/realms/local"
	}
	if err := validateLoopbackIssuer(c.issuer, listenAddr.Port()); err != nil {
		return err
	}
	if !strict.CleanTrimmed(c.certFile) {
		return errors.New("cert file path is required")
	}
	if !strict.CleanTrimmed(c.keyFile) {
		return errors.New("key file path is required")
	}
	if err := (identity.Profile{ClientID: c.clientID, Audience: c.audience}).Validate(); err != nil {
		return err
	}
	if !strict.CleanTrimmed(c.subject) {
		return errors.New("subject must be non-empty trimmed text")
	}
	if c.scope != "" {
		for scope := range strings.SplitSeq(c.scope, " ") {
			if !identity.ValidScope(scope) {
				return fmt.Errorf("invalid scope token %q", scope)
			}
		}
	}
	if c.ttl <= 0 || c.ttl > maxTTL {
		return fmt.Errorf("ttl must be positive and at most %s", maxTTL)
	}
	if c.tokenFile != "" && !strict.CleanTrimmed(c.tokenFile) {
		return errors.New("token-file path must be trimmed text")
	}
	return nil
}

func parseLoopbackListen(raw string) (netip.AddrPort, error) {
	ap, err := netip.ParseAddrPort(raw)
	if err != nil || ap.String() != raw || ap.Port() == 0 {
		return netip.AddrPort{}, fmt.Errorf("listen %q must be a canonical loopback IP and nonzero port", raw)
	}
	addr := ap.Addr()
	if addr.Zone() != "" || addr.Is4In6() || !addr.IsLoopback() {
		return netip.AddrPort{}, fmt.Errorf("refusing non-loopback listen address %q", raw)
	}
	return ap, nil
}

func validateLoopbackIssuer(issuer string, listenPort uint16) error {
	if err := (identity.TrustSource{Issuer: issuer, CAFile: "unused"}).Validate(); err != nil {
		return fmt.Errorf("invalid issuer %q: %w", issuer, err)
	}
	u, err := url.Parse(issuer)
	if err != nil {
		return fmt.Errorf("invalid issuer %q: %w", issuer, err)
	}
	host := u.Hostname()
	if host != "localhost" {
		ip, err := netip.ParseAddr(host)
		if err != nil || ip.Zone() != "" || ip.Is4In6() || !ip.IsLoopback() {
			return fmt.Errorf("refusing non-loopback issuer host %q", host)
		}
	}
	issuerPort := u.Port()
	if issuerPort == "" {
		issuerPort = "443"
	}
	wantPort := strconv.Itoa(int(listenPort))
	if issuerPort != wantPort {
		return fmt.Errorf("issuer port %q must match listen port %s", issuerPort, wantPort)
	}
	return nil
}

func newIssuer(cfg config, now func() time.Time) (*issuerServer, error) {
	tlsCert, err := tlskeypair.Load(cfg.certFile, cfg.keyFile, x509.ExtKeyUsageServerAuth, configerr.New("localoidc"))
	if err != nil {
		return nil, err
	}
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, fmt.Errorf("generate RSA signing key: %w", err)
	}
	kid := "local-" + rand.Text()[:12]
	pubJWK := jose.JSONWebKey{
		Key:       &priv.PublicKey,
		KeyID:     kid,
		Algorithm: string(jose.RS256),
		Use:       "sig",
	}
	jwksJSON, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{pubJWK}})
	if err != nil {
		return nil, fmt.Errorf("marshal JWKS: %w", err)
	}

	u, err := url.Parse(cfg.issuer)
	if err != nil {
		return nil, err
	}
	origin := "https://" + u.Host
	issuerPath := strings.TrimSuffix(u.Path, "/")
	discoveryPath := issuerPath + "/.well-known/openid-configuration"
	discoveryURL := origin + discoveryPath
	jwksURL := origin + jwksPath

	discoveryJSON, err := json.Marshal(discoveryDocument{
		Issuer:                           cfg.issuer,
		JWKSURI:                          jwksURL,
		IDTokenSigningAlgValuesSupported: []string{string(jose.RS256)},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal discovery document: %w", err)
	}

	issuedAt := now().UTC()
	expiresAt := issuedAt.Add(cfg.ttl)
	token, err := signAccessToken(priv, kid, cfg, issuedAt, expiresAt)
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+discoveryPath, writeStaticJSON(discoveryJSON))
	mux.HandleFunc("GET "+jwksPath, writeStaticJSON(jwksJSON))

	return &issuerServer{
		cfg:           cfg,
		discoveryPath: discoveryPath,
		discoveryURL:  discoveryURL,
		jwksURL:       jwksURL,
		discoveryJSON: discoveryJSON,
		jwksJSON:      jwksJSON,
		token:         token,
		expiresAt:     expiresAt,
		tlsConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{tlsCert},
		},
		handler: mux,
	}, nil
}

func signAccessToken(priv *rsa.PrivateKey, kid string, cfg config, issuedAt, expiresAt time.Time) (string, error) {
	signingKey := jose.SigningKey{
		Algorithm: jose.RS256,
		Key: &jose.JSONWebKey{
			Key:       priv,
			KeyID:     kid,
			Algorithm: string(jose.RS256),
		},
	}
	opts := (&jose.SignerOptions{}).WithType("at+jwt")
	signer, err := jose.NewSigner(signingKey, opts)
	if err != nil {
		return "", fmt.Errorf("create JWS signer: %w", err)
	}
	payload, err := json.Marshal(accessTokenClaims{
		Issuer:   cfg.issuer,
		Audience: cfg.audience,
		ClientID: cfg.clientID,
		Subject:  cfg.subject,
		TokenID:  rand.Text(),
		IssuedAt: issuedAt.Unix(),
		Expires:  expiresAt.Unix(),
		Scope:    cfg.scope,
	})
	if err != nil {
		return "", fmt.Errorf("marshal access token claims: %w", err)
	}
	jws, err := signer.Sign(payload)
	if err != nil {
		return "", fmt.Errorf("sign access token: %w", err)
	}
	return jws.CompactSerialize()
}

func writeStaticJSON(body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}
}

func start(ctx context.Context, cfg config, ln net.Listener, stdout, stderr io.Writer) (*runningIssuer, error) {
	iss, err := newIssuer(cfg, time.Now)
	if err != nil {
		return nil, err
	}
	ownedListener := false
	if ln == nil {
		var lc net.ListenConfig
		ln, err = lc.Listen(ctx, "tcp", cfg.listen)
		if err != nil {
			return nil, err
		}
		ownedListener = true
	}
	if cfg.tokenFile != "" {
		if err := writeTokenFile(cfg.tokenFile, iss.token); err != nil {
			if ownedListener {
				_ = ln.Close()
			}
			return nil, err
		}
	}

	httpServer := &http.Server{
		Addr:              cfg.listen,
		Handler:           iss.handler,
		TLSConfig:         iss.tlsConfig,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	tlsListener := tls.NewListener(ln, iss.tlsConfig)
	serveErr := make(chan error, 1)
	go func() {
		err := httpServer.Serve(tlsListener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	printStartup(stdout, stderr, iss)
	return &runningIssuer{
		issuer:   iss,
		server:   httpServer,
		listener: ln,
		serveErr: serveErr,
	}, nil
}

func (r *runningIssuer) wait(ctx context.Context) error {
	select {
	case err := <-r.serveErr:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		shutdownErr := r.server.Shutdown(shutdownCtx)
		serveErr := <-r.serveErr
		return errors.Join(shutdownErr, serveErr)
	}
}

func printStartup(stdout, stderr io.Writer, iss *issuerServer) {
	if stderr != nil {
		_, _ = fmt.Fprintln(stderr, "localoidc: LOCAL LOOPBACK DEVELOPMENT ONLY — never use outside your workstation")
		_, _ = fmt.Fprintf(stderr, "localoidc: listening=https://%s issuer=%s\n", iss.cfg.listen, iss.cfg.issuer)
		_, _ = fmt.Fprintf(stderr, "localoidc: discovery=%s jwks=%s\n", iss.discoveryURL, iss.jwksURL)
		if iss.cfg.tokenFile != "" {
			_, _ = fmt.Fprintf(stderr, "localoidc: token_file=%s subject=%s audience=%s client_id=%s expires_at=%s\n",
				iss.cfg.tokenFile, iss.cfg.subject, iss.cfg.audience, iss.cfg.clientID, iss.expiresAt.Format(time.RFC3339))
		} else {
			_, _ = fmt.Fprintf(stderr, "localoidc: subject=%s audience=%s client_id=%s expires_at=%s\n",
				iss.cfg.subject, iss.cfg.audience, iss.cfg.clientID, iss.expiresAt.Format(time.RFC3339))
		}
	}
	if iss.cfg.tokenFile == "" && stdout != nil {
		_, _ = fmt.Fprintln(stdout, iss.token)
	}
}

func writeTokenFile(target, token string) error {
	if target == "" || os.IsPathSeparator(target[len(target)-1]) {
		return fmt.Errorf("invalid token-file path %q", target)
	}
	dir := filepath.Dir(target)
	base := filepath.Base(target)
	if base == "" || base == "." || base == ".." || base == string(filepath.Separator) {
		return fmt.Errorf("invalid token-file path %q", target)
	}
	if err := ensureNotSymlinkOrNonRegular(os.Lstat(target)); err != nil {
		return fmt.Errorf("refusing token-file %q: %w", target, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create token-file directory: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open token-file directory: %w", err)
	}
	defer func() { _ = root.Close() }()

	if err := ensureNotSymlinkOrNonRegular(root.Lstat(base)); err != nil {
		return fmt.Errorf("refusing token-file %q: %w", target, err)
	}

	tmpName := ".localoidc-" + rand.Text() + ".tmp"
	f, err := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create temporary token file: %w", err)
	}
	cleanup := func() {
		_ = f.Close()
		_ = root.Remove(tmpName)
	}
	if err := f.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("chmod temporary token file: %w", err)
	}
	if _, err := f.WriteString(token + "\n"); err != nil {
		cleanup()
		return fmt.Errorf("write temporary token file: %w", err)
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temporary token file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = root.Remove(tmpName)
		return fmt.Errorf("close temporary token file: %w", err)
	}
	if err := ensureNotSymlinkOrNonRegular(root.Lstat(base)); err != nil {
		_ = root.Remove(tmpName)
		return fmt.Errorf("refusing token-file %q: %w", target, err)
	}
	if err := root.Rename(tmpName, base); err != nil {
		_ = root.Remove(tmpName)
		return fmt.Errorf("replace token file: %w", err)
	}
	return nil
}

func ensureNotSymlinkOrNonRegular(info fs.FileInfo, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("path is a symbolic link")
	}
	if !info.Mode().IsRegular() {
		return errors.New("path is not a regular file")
	}
	return nil
}

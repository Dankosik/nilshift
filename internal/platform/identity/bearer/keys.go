package identity

import (
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

const (
	accessJWTType = "at+jwt"
	loginJWTType  = "JWT"
	logoutJWTType = "logout+jwt"
)

var allSafeAlgs = []jose.SignatureAlgorithm{
	jose.RS256, jose.RS384, jose.RS512,
	jose.PS256, jose.PS384, jose.PS512,
	jose.ES256, jose.ES384, jose.ES512,
	jose.EdDSA,
}

func parseAllowedAlgs(in []string) ([]jose.SignatureAlgorithm, error) {
	if len(in) == 0 {
		return []jose.SignatureAlgorithm{jose.RS256}, nil
	}
	out := make([]jose.SignatureAlgorithm, 0, len(in))
	for i, raw := range in {
		alg := jose.SignatureAlgorithm(raw)
		if !slices.Contains(allSafeAlgs, alg) {
			return nil, fmt.Errorf("identity signing algorithm at index %d is not an allowed asymmetric algorithm: %w", i, ErrConfig.Field("AllowedAlgs", configerr.Unsupported))
		}
		if slices.Contains(out, alg) {
			return nil, fmt.Errorf("duplicate identity signing algorithm: %w", ErrConfig.Field("AllowedAlgs", configerr.Conflict))
		}
		out = append(out, alg)
	}
	return out, nil
}

func (t *Trust) fetchKeys(ctx context.Context, endpoint string) (map[string]jose.JSONWebKey, error) {
	ctx, cancel := context.WithTimeout(ctx, t.cfg.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return nil, ErrUnavailable
	}
	resp, err := t.httpClient(0, t.cfg.MaxBytes).Do(req)
	if err != nil {
		return nil, fetchError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, ErrUnavailable
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil || ctx.Err() != nil {
		return nil, fetchError(ctx, err)
	}
	return parseJWKS(body, t.allowedAlgs)
}

type rawJWKS struct {
	Keys []jsontext.Value `json:"keys"`
}

type rawJWKMeta struct {
	KID    string   `json:"kid"`
	USE    string   `json:"use"`
	ALG    string   `json:"alg"`
	KeyOps []string `json:"key_ops"`
	D      string   `json:"d"`
	K      string   `json:"k"`
	X5U    string   `json:"x5u"`
}

func parseJWKS(body []byte, allowed []jose.SignatureAlgorithm) (map[string]jose.JSONWebKey, error) {
	var set rawJWKS
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, ErrUnavailable
	}
	keys := make(map[string]jose.JSONWebKey, len(set.Keys))
	for _, entry := range set.Keys {
		var meta rawJWKMeta
		if err := json.Unmarshal(entry, &meta); err != nil {
			return nil, ErrUnavailable
		}
		if meta.D != "" || meta.K != "" {
			return nil, ErrUnavailable
		}
		if meta.ALG == "" && len(allowed) == 1 {
			meta.ALG = string(allowed[0])
		}
		if meta.X5U != "" || (meta.USE != "" && meta.USE != "sig") ||
			!slices.Contains(allowed, jose.SignatureAlgorithm(meta.ALG)) || !strict.CleanTrimmed(meta.KID) ||
			(meta.KeyOps != nil && !slices.Equal(meta.KeyOps, []string{"verify"})) {
			continue
		}
		var jwk jose.JSONWebKey
		if err := jwk.UnmarshalJSON(entry); err != nil || !jwk.Valid() || !jwk.IsPublic() || !validPublicKey(jwk.Key, meta.ALG) {
			continue
		}
		if _, dup := keys[meta.KID]; dup {
			return nil, ErrUnavailable
		}
		jwk.Algorithm = meta.ALG
		keys[meta.KID] = jwk
	}
	if len(keys) == 0 {
		return nil, ErrUnavailable
	}
	return keys, nil
}

func validPublicKey(key any, alg string) bool {
	switch pub := key.(type) {
	case *rsa.PublicKey:
		return pub.N.BitLen() >= 2048 && (strings.HasPrefix(alg, "RS") || strings.HasPrefix(alg, "PS"))
	case *ecdsa.PublicKey:
		switch pub.Curve {
		case elliptic.P256():
			return alg == string(jose.ES256)
		case elliptic.P384():
			return alg == string(jose.ES384)
		case elliptic.P521():
			return alg == string(jose.ES512)
		default:
			return false
		}
	case ed25519.PublicKey:
		return alg == string(jose.EdDSA)
	default:
		return false
	}
}

func (t *Trust) verifyJWS(ctx context.Context, raw, wantType string) ([]byte, error) {
	head, _, ok := strings.Cut(raw, ".")
	if !ok {
		return nil, ErrInvalid
	}
	header, err := base64.RawURLEncoding.DecodeString(head)
	if err != nil || !jsontext.Value(header).IsValid() {
		return nil, ErrInvalid
	}
	jws, err := jose.ParseSignedCompact(raw, t.allowedAlgs)
	if err != nil || len(jws.Signatures) != 1 || len(jws.Signatures[0].Signature) == 0 {
		return nil, ErrInvalid
	}
	if !jsontext.Value(jws.UnsafePayloadWithoutVerification()).IsValid() {
		return nil, ErrInvalid
	}
	hdr := jws.Signatures[0].Header
	if !validJWSHeader(hdr, wantType) {
		return nil, ErrInvalid
	}

	snap := t.snapshot(ctx)
	key, ok := snap.keys[hdr.KeyID]
	if !ok {
		return nil, cmp.Or(snap.refreshErr, ErrInvalid)
	}
	if key.Algorithm != hdr.Algorithm {
		return nil, ErrInvalid
	}
	payload, err := jws.Verify(&key)
	if err != nil {
		return nil, ErrInvalid
	}
	return payload, nil
}

func validJWSHeader(hdr jose.Header, wantType string) bool {
	if !strict.CleanTrimmed(hdr.KeyID) || hdr.JSONWebKey != nil {
		return false
	}
	for _, forbidden := range []jose.HeaderKey{"jku", "x5u", "crit", "b64"} {
		if _, present := hdr.ExtraHeaders[forbidden]; present {
			return false
		}
	}
	value, present := hdr.ExtraHeaders[jose.HeaderType]
	typ, isString := value.(string)
	if present && !isString {
		return false
	}
	switch wantType {
	case accessJWTType:
		return strings.TrimPrefix(strings.ToLower(typ), "application/") == accessJWTType
	case loginJWTType:
		return typ == "" || typ == loginJWTType
	case logoutJWTType:
		return typ == logoutJWTType
	default:
		return false
	}
}

package app

import (
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v3"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
)

type Config struct {
	bearerapi.Config `yaml:",inline"`
	TeamID           string `yaml:"TeamID"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.TeamID) {
		return configerr.New("invitations").Field("TeamID", configerr.Invalid)
	}
	return nil
}

type MailConfig struct {
	Config         `yaml:",inline"`
	ResendDisabled yaml.Node `yaml:"ResendDisabled,omitempty"`
}

func (c MailConfig) Validate() error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	_, err := c.decodeResendDisabled()
	return err
}

func (c MailConfig) decodeResendDisabled() (bool, error) {
	if c.ResendDisabled.IsZero() {
		return false, nil
	}
	var disabled bool
	if c.ResendDisabled.ShortTag() != "!!bool" || c.ResendDisabled.Decode(&disabled) != nil {
		return false, bearerapi.ErrConfig.Field("ResendDisabled", configerr.Invalid)
	}
	return disabled, nil
}

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Scope: string(svc.GetInvitation), Writes: []postgres.WriteBudget{svc.Writes()},
	}
}

func Main(profile svc.Profile) {
	bearerapi.Main(Options(), Mount(profile))
}

func Mount(profile svc.Profile) bearerapi.Mount[Config] {
	return mount(profile, nil)
}

func MountWithMail(
	attach func(*proc.Scope, *pgxpool.Pool) (svc.EnqueueMailTx, error),
	registerResend func(*http.ServeMux, *svc.ServiceContext),
) bearerapi.Mount[MailConfig] {
	if registerResend == nil {
		return nil
	}
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c MailConfig, extra *proc.Scope) (bearerapi.Checks, error) {
		disabled, err := c.decodeResendDisabled()
		if err != nil {
			return bearerapi.Checks{}, err
		}
		return mount(svc.WithMail(attach, disabled), registerResend)(mux, pool, c.Config, extra)
	}
}

func mount(profile svc.Profile, registerResend func(*http.ServeMux, *svc.ServiceContext)) bearerapi.Mount[Config] {
	if profile == nil {
		return nil
	}
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, extra *proc.Scope) (bearerapi.Checks, error) {
		inv, err := profile(extra, pool)
		if err != nil {
			return bearerapi.Checks{}, err
		}
		service, err := svc.NewServiceContext(c.MaxBytes, c.TeamID, inv)
		if err != nil {
			return bearerapi.Checks{}, configerr.ErrAssembly
		}
		handler.Mount(mux, service)
		checks := bearerapi.Checks{Schema: inv.CheckSchema, Access: inv.CheckStoreAccess}
		if registerResend != nil {
			checks.Schema = inv.CheckSchemaWithResend
			if err := extra.Require(inv.CheckResendAccess); err != nil {
				return bearerapi.Checks{}, err
			}
			registerResend(mux, service)
		}
		return checks, nil
	}
}

package app

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v4"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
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
	registerResend func(*svc.ServiceContext) web.Routes,
) bearerapi.Mount[MailConfig] {
	if registerResend == nil {
		return nil
	}
	return func(pool *pgxpool.Pool, c MailConfig, extra *proc.Scope) (bearerapi.API, error) {
		disabled, err := c.decodeResendDisabled()
		if err != nil {
			return bearerapi.API{}, err
		}
		return mount(svc.WithMail(attach, disabled), registerResend)(pool, c.Config, extra)
	}
}

func mount(profile svc.Profile, registerResend func(*svc.ServiceContext) web.Routes) bearerapi.Mount[Config] {
	if profile == nil {
		return nil
	}
	return func(pool *pgxpool.Pool, c Config, extra *proc.Scope) (bearerapi.API, error) {
		inv, err := profile(extra, pool)
		if err != nil {
			return bearerapi.API{}, err
		}
		service, err := svc.NewServiceContext(c.MaxBytes, c.TeamID, inv)
		if err != nil {
			return bearerapi.API{}, configerr.ErrAssembly
		}
		checks := bearerapi.API{Routes: []web.Routes{handler.Routes(service)}, Checks: pgapi.Checks(inv.Checks())}
		if registerResend != nil {
			checks.Schema = inv.CheckSchemaWithResend
			if err := extra.Require(inv.CheckResendAccess); err != nil {
				return bearerapi.API{}, err
			}
			checks.Routes = append(checks.Routes, registerResend(service))
		}
		return checks, nil
	}
}

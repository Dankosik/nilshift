package app

import (
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web/bearerapi"
)

type Config struct {
	bearerapi.Config `yaml:",inline"`
	TenantID         string `yaml:"TenantID"`
	Accepting        bool   `yaml:"Accepting"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.TenantID) {
		return bearerapi.ErrConfig.Field("TenantID", configerr.Invalid)
	}
	return nil
}

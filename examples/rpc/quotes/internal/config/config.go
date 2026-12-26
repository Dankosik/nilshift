package config

import "example.com/backend/internal/platform/service"

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Peers               struct {
		Rates service.Peer `yaml:"Rates"`
	} `yaml:"Peers"`
}

func (c Config) Validate() error {
	return c.Peers.Rates.Validate(c.LocalConfig)
}

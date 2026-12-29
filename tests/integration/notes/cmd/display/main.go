package main

import (
	"net/http"

	"example.com/backend/internal/platform/managedhttp"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/valkeyview"
	"example.com/backend/tests/integration/notes/internal/display"
)

type config struct {
	managedhttp.Config `yaml:",inline"`
	Cache              *redis.Config `yaml:"Cache"`
}

func main() {
	managedhttp.MainLocal("notes", "tests/integration/notes/cmd/display/display.yaml", mount)
}

func mount(mux *http.ServeMux, c config, life *proc.Scope) error {
	cache, err := valkeyview.Attach(life, c.Cache)
	if err != nil {
		return err
	}
	return display.Mount(life, mux, c.MaxBytes, cache)
}

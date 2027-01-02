package main

import (
	"net/http"

	"github.com/redis/go-redis/v9/logging"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/cache/valkeyview"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web/managedhttp"
	"example.com/backend/tests/integration/notes/internal/display"
)

type config struct {
	managedhttp.Config `yaml:",inline"`
	Cache              *redis.Config `yaml:"Cache"`
}

func main() {
	logging.Disable()
	managedhttp.MainLocal("notes", "tests/integration/notes/cmd/display/display.yaml", mount)
}

func mount(mux *http.ServeMux, c config, life *proc.Scope) error {
	cache, err := valkeyview.Attach(life, c.Cache)
	if err != nil {
		return err
	}
	return display.Mount(life, mux, c.MaxBytes, cache)
}

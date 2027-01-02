package main

import (
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/jobs/mailapi"
)

func main() {
	bearerapi.Main(app.Options(), mailapi.Mount())
}

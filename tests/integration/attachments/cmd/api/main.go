package main

import (
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/tests/integration/attachments/internal/app"
)

func main() {
	bearerapi.MainPrepared(app.Options(), app.Prepare)
}

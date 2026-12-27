package main

import (
	"example.com/backend/examples/attachments/internal/app"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.MainPrepared(app.Options(), app.Prepare)
}

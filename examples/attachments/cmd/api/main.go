package main

import (
	"example.com/backend/examples/attachments/internal/app"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.Prepared(app.Options(), app.Prepare)
}

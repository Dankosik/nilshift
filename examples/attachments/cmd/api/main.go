package main

import (
	"example.com/backend/examples/attachments/internal/app"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.Main(app.Options(), app.Mount)
}

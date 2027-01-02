package main

import (
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func main() {
	bearerapi.Main(notes.Options(), notes.Mount)
}

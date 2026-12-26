package main

import (
	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.Main(notes.Options(), notes.Mount)
}

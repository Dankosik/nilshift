package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"example.com/backend/examples/notes/internal/notes"
	"example.com/backend/internal/platform/service/configerr"
)

func main() {
	flags := flag.NewFlagSet("notes", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "etc/notes.yaml", "service configuration")
	space := flags.Int64("space", 0, "local space ID")
	actor := flags.Int64("actor", 0, "local editor ID")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "notes", configerr.New("config").Field("", "invalid_flags"))
		os.Exit(1)
	}
	notes.Main(*file, *space, *actor, func() bool { return *space > 0 && *actor > 0 })
}

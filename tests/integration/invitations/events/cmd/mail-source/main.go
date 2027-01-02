package main

import (
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/tests/integration/invitations/rpc/mailserver"
)

func main() {
	opts := mailserver.Options()
	opts.ConfigFile = "tests/integration/invitations/events/cmd/mail-source/source.yaml"
	pgpeer.Main(opts, mailserver.CheckAccess, mailserver.Mount)
}

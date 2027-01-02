package main

import (
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/tests/integration/invitations/rpc/mailserver"
)

func main() {
	pgpeer.Main("tests/integration/invitations/events/cmd/mail-source/source.yaml", mailserver.Options(), mailserver.CheckAccess, mailserver.Mount)
}

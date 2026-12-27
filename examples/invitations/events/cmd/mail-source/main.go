package main

import (
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/pgpeer"
)

func main() {
	pgpeer.Main("examples/invitations/events/cmd/mail-source/source.yaml", mailserver.Options(), mailserver.CheckAccess, mailserver.Register)
}

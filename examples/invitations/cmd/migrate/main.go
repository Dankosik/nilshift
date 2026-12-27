package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.WithReceiptVerification(migrate.Options{
		Owner: "invitations",
		Roles: []string{"app"},
		Base:  invitations.Migrations(),
	}).Main()
}

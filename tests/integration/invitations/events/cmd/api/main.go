package main

import (
	"example.com/backend/tests/integration/invitations/events/producer"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

func main() {
	app.Main(svc.WithDelivery(producer.Attach))
}

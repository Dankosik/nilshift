package main

import "example.com/backend/tests/integration/invitations/events/mail/subscriber"

func main() {
	subscriber.Runner().Main("tests/integration/invitations/events/mail/cmd/subscriber/subscriber.yaml")
}

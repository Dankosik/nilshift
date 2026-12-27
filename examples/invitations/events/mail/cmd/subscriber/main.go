package main

import "example.com/backend/examples/invitations/events/mail/subscriber"

func main() {
	subscriber.Runner().Main("examples/invitations/events/mail/cmd/subscriber/subscriber.yaml")
}

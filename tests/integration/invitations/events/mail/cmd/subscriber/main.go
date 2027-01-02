package main

import "example.com/backend/tests/integration/invitations/events/mail/subscriber"

func main() {
	sub := subscriber.Runner()
	sub.ConfigFile = "tests/integration/invitations/events/mail/cmd/subscriber/subscriber.yaml"
	sub.Main()
}

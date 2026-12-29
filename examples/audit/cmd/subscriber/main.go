package main

import "example.com/backend/examples/audit"

func main() {
	audit.Subscriber().Main("examples/audit/etc/audit.yaml")
}

package main

import "example.com/backend/examples/audit"

func main() {
	sub := audit.Subscriber()
	sub.ConfigFile = "examples/audit/etc/audit.yaml"
	sub.Main()
}

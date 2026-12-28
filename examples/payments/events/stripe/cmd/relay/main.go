package main

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/striperelay"
)

func main() {
	striperelay.Runner(outcome.Publication()).Command("").Main()
}

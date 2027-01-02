package main

import "example.com/backend/examples/worker"

func main() {
	worker.Command("examples/worker/cmd/worker/worker.yaml").Main()
}

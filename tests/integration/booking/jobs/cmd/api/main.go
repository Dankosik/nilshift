package main

import (
	"example.com/backend/tests/integration/booking"
	"example.com/backend/tests/integration/booking/internal/app"
	"example.com/backend/tests/integration/booking/jobs/producer"
)

func main() {
	app.Main(&booking.Delivery{Attach: producer.Attach})
}

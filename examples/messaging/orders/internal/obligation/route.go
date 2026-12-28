package obligation

import (
	"example.com/backend/examples/messaging/internal/drafted"
	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/outbox/record"
)

var Drafted = outbox.Route[*v1.OrderDrafted]{Stream: drafted.Destination, Contract: drafted.Contract}

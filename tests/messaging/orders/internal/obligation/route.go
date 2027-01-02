package obligation

import (
	"example.com/backend/examples/audit/drafted"
	v1 "example.com/backend/examples/audit/gen/events/orders/v1"
	"example.com/backend/internal/platform/messaging/outbox"
)

var Drafted = outbox.Route[*v1.OrderDrafted]{Stream: drafted.Destination, Contract: drafted.Contract}

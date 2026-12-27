package delivery

import (
	"example.com/backend/internal/platform/event"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var Move = event.Binding{Subject: "shipments.moved.v1", Source: "urn:shipping", Type: "shipping.move", Schema: "urn:shipping:distance"}

func Decode(msg event.Message) (event.Identity, int64, error) {
	id, metres, err := Move.DecodeProto[wrapperspb.Int64Value](msg)
	if err != nil {
		return event.Identity{}, 0, err
	}
	if metres.GetValue() <= 0 || id.Revision < 1 {
		return event.Identity{}, 0, event.ErrInvalid
	}
	return id, metres.GetValue(), nil
}

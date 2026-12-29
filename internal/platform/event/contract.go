package event

import "google.golang.org/protobuf/proto"

type Contract[P proto.Message] struct {
	subject    Subject
	newPayload func() P
	validate   func(Occurrence, P) bool
}

type messagePointer[T any] interface {
	*T
	proto.Message
}

func Proto[T any, P messagePointer[T]](subject Subject, validate func(Occurrence, P) bool) Contract[P] {
	if !subject.Valid() || validate == nil {
		return Contract[P]{}
	}
	return Contract[P]{
		subject:    subject,
		newPayload: func() P { return P(new(T)) },
		validate:   validate,
	}
}

func (c Contract[P]) Valid() bool {
	return c.validate != nil
}

func (c Contract[P]) accepts(o Occurrence, payload P) bool {
	o.OccurredAt = o.OccurredAt.UTC()
	return c.validate(o, payload)
}

func (c Contract[P]) Encode(id string, o Occurrence, payload P) (Message, error) {
	if !c.Valid() {
		return Message{}, ErrInvalid
	}
	data, err := marshalPayload(payload)
	if err != nil || !c.accepts(o, payload) {
		return Message{}, ErrInvalid
	}
	return c.subject.Encode(id, o, data)
}

func (c Contract[P]) Decode(m Message) (Identity, P, error) {
	var zero P
	if !c.Valid() {
		return Identity{}, zero, ErrInvalid
	}
	id, data, err := c.subject.Decode(m)
	if err != nil {
		return Identity{}, zero, err
	}
	p, err := c.DecodePayload(id, data)
	if err != nil {
		return Identity{}, zero, err
	}
	return id, p, nil
}

func (c Contract[P]) DecodePayload(id Identity, data []byte) (P, error) {
	var zero P
	if !c.Valid() || id.Subject != string(c.subject) {
		return zero, ErrInvalid
	}
	p := c.newPayload()
	if proto.Unmarshal(data, p) != nil || !c.accepts(id.Occurrence, p) {
		return zero, ErrInvalid
	}
	return p, nil
}

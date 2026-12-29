package event

import "google.golang.org/protobuf/proto"

type Contract[P proto.Message] struct {
	subject    Subject
	newPayload func() P
	validate   func(Occurrence, P) bool
}

func Proto[T any, P interface {
	*T
	proto.Message
}](subject Subject, validate func(Occurrence, P) bool) Contract[P] {
	return Contract[P]{
		subject:    subject,
		newPayload: func() P { return P(new(T)) },
		validate:   validate,
	}
}

func (c Contract[P]) Valid() bool {
	return c.subject.Valid() && c.validate != nil && c.newPayload != nil
}

func (c Contract[P]) Encode(id string, o Occurrence, payload P) (Message, error) {
	data, err := marshalPayload(payload)
	if err != nil {
		return Message{}, err
	}
	o.OccurredAt = o.OccurredAt.UTC()
	if !c.Valid() || !c.validate(o, payload) {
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
	id.OccurredAt = id.OccurredAt.UTC()
	p := c.newPayload()
	if proto.Unmarshal(data, p) != nil || !c.validate(id.Occurrence, p) {
		return zero, ErrInvalid
	}
	return p, nil
}

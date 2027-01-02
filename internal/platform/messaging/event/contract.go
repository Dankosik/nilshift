package event

import "google.golang.org/protobuf/proto"

// Contract binds a Subject to a Protobuf payload type P and domain validator
// for symmetric encoding and decoding. The zero value is invalid.
type Contract[P proto.Message] struct {
	subject    Subject
	newPayload func() P
	validate   func(Occurrence, P) bool
}

// Proto constructs a Contract for subject and payload type P. validate is
// called with OccurredAt normalized to UTC on both Encode and Decode. Invalid
// subjects or nil validators return a zero Contract where Valid is false.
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

// Valid reports whether c was constructed with a valid subject and validator.
func (c Contract[P]) Valid() bool {
	return c.validate != nil
}

func (c Contract[P]) accepts(o Occurrence, payload P) bool {
	o.OccurredAt = o.OccurredAt.UTC()
	return c.validate(o, payload)
}

// Encode validates id, o, and payload against c and serializes them into a
// Message for c's subject.
func (c Contract[P]) Encode(id string, o Occurrence, payload P) (Message, error) {
	if !c.Valid() || !isValidMessage(payload) {
		return Message{}, ErrInvalid
	}
	e, ok := newEnvelope(c.subject, id, o)
	if !ok || !c.accepts(o, payload) {
		return Message{}, ErrInvalid
	}
	data, err := marshalPayload(payload)
	if err != nil {
		return Message{}, err
	}
	e.Payload = data
	return marshalEnvelope(e)
}

// Decode decodes m's envelope, verifies subject membership (ErrUnsupported on
// subject mismatch), and unmarshals and validates the Protobuf payload.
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

// DecodePayload unmarshals raw payload bytes for an already-parsed Identity id
// and validates them against c's subject and validator.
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

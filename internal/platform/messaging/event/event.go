// Package event defines versioned Protobuf event envelopes, subjects, and typed
// payload contracts for durable outbox and inbox messaging.
package event

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"example.com/backend/internal/platform/service/strict"
)

const (
	uuidVersion7       = 7
	uuidVariantRFC9562 = 2
)

var (
	// ErrUnsupported indicates a valid message targets a different subject than expected.
	ErrUnsupported = errors.New("unsupported event contract")
	// ErrInvalid indicates a malformed envelope, invalid metadata, or rejected payload.
	ErrInvalid = errors.New("invalid event")
)

// Message pairs a NATS subject with its serialized Envelope bytes.
type Message struct {
	Subject string
	Data    []byte
}

// Subject is a concrete NATS event subject without wildcards or empty segments.
type Subject string

// Occurrence captures domain metadata carried inside an event envelope.
type Occurrence struct {
	// Entity identifies the aggregate or domain entity; must be non-empty clean text.
	Entity string
	// Revision is the non-negative entity revision for this event.
	Revision int64
	// OccurredAt is the non-zero timestamp when the event occurred.
	OccurredAt time.Time
	// CausationID optionally links to a distinct UUIDv7 causing event ID.
	CausationID string
}

// Identity holds validated envelope metadata and the SHA-256 digest of the raw
// serialized Envelope bytes.
type Identity struct {
	Occurrence
	Subject string
	ID      string
	Digest  [sha256.Size]byte
}

type messagePointer[T any] interface {
	*T
	proto.Message
}

// Valid reports whether s is a clean, concrete NATS subject without wildcards
// (* or >), leading/trailing dots, or empty segments.
func (s Subject) Valid() bool {
	v := string(s)
	return strict.CleanToken(v) &&
		!strings.ContainsAny(v, "*>") &&
		!strings.HasPrefix(v, ".") &&
		!strings.HasSuffix(v, ".") &&
		!strings.Contains(v, "..")
}

// ValidID reports whether s is a canonical RFC 9562 UUIDv7 string.
func ValidID(s string) bool {
	id, ok := strict.ParseUUID(s)
	return ok && id[6]>>4 == uuidVersion7 && id[8]>>6 == uuidVariantRFC9562
}

func validEnvelope(e *Envelope) bool {
	if !Subject(e.GetSubject()).Valid() || !ValidID(e.GetId()) {
		return false
	}
	if cause := e.GetCausationId(); cause != "" && (cause == e.GetId() || !ValidID(cause)) {
		return false
	}
	if e.GetEntityId() == "" || !strict.CleanText(e.GetEntityId()) || e.GetRevision() < 0 {
		return false
	}
	at := e.GetOccurredAt()
	return at.CheckValid() == nil && !at.AsTime().IsZero()
}

func newEnvelope(subject Subject, id string, o Occurrence) (*Envelope, bool) {
	e := &Envelope{
		Subject:     string(subject),
		Id:          id,
		EntityId:    o.Entity,
		Revision:    o.Revision,
		OccurredAt:  timestamppb.New(o.OccurredAt),
		CausationId: o.CausationID,
	}
	if !validEnvelope(e) {
		return nil, false
	}
	return e, true
}

func marshalEnvelope(e *Envelope) (Message, error) {
	raw, err := proto.Marshal(e)
	if err != nil {
		return Message{}, ErrInvalid
	}
	return Message{Subject: e.GetSubject(), Data: raw}, nil
}

func isValidMessage(m proto.Message) bool {
	return m != nil && m.ProtoReflect().IsValid()
}

func marshalPayload(payload proto.Message) ([]byte, error) {
	if !isValidMessage(payload) {
		return nil, ErrInvalid
	}
	data, err := proto.Marshal(payload)
	if err != nil {
		return nil, ErrInvalid
	}
	return data, nil
}

// Encode validates s, UUIDv7 id, and Occurrence o, then marshals the resulting
// Envelope with raw payload data.
func (s Subject) Encode(id string, o Occurrence, data []byte) (Message, error) {
	e, ok := newEnvelope(s, id, o)
	if !ok {
		return Message{}, ErrInvalid
	}
	e.Payload = data
	return marshalEnvelope(e)
}

// EncodeProto marshals payload into Protobuf bytes and wraps it in a validated
// Envelope for subject s.
func (s Subject) EncodeProto(id string, o Occurrence, payload proto.Message) (Message, error) {
	e, ok := newEnvelope(s, id, o)
	if !ok {
		return Message{}, ErrInvalid
	}
	data, err := marshalPayload(payload)
	if err != nil {
		return Message{}, err
	}
	e.Payload = data
	return marshalEnvelope(e)
}

// DigestHex returns the lowercase hexadecimal SHA-256 digest of the envelope bytes.
func (id Identity) DigestHex() string {
	return hex.EncodeToString(id.Digest[:])
}

// Decode unmarshals and validates a serialized Envelope, returning its Identity
// (with SHA-256 digest over data) and raw payload bytes.
func Decode(data []byte) (Identity, []byte, error) {
	var e Envelope
	if proto.Unmarshal(data, &e) != nil || !validEnvelope(&e) {
		return Identity{}, nil, ErrInvalid
	}
	id := Identity{
		Entity:      e.GetEntityId(),
		Revision:    e.GetRevision(),
		OccurredAt:  e.GetOccurredAt().AsTime(),
		CausationID: e.GetCausationId(),
		Subject:     e.GetSubject(),
		ID:          e.GetId(),
		Digest:      sha256.Sum256(data),
	}
	return id, e.GetPayload(), nil
}

func decodeMessage(m Message) (Identity, []byte, error) {
	id, data, err := Decode(m.Data)
	if err != nil || id.Subject != m.Subject {
		return Identity{}, nil, ErrInvalid
	}
	return id, data, nil
}

// Parse decodes and validates m's envelope and checks that the envelope subject
// matches m.Subject.
func Parse(m Message) (Identity, error) {
	id, _, err := decodeMessage(m)
	return id, err
}

// Decode decodes m, verifying that the envelope subject equals m.Subject
// (otherwise ErrInvalid) and equals s (otherwise ErrUnsupported).
func (s Subject) Decode(m Message) (Identity, []byte, error) {
	id, data, err := decodeMessage(m)
	if err != nil {
		return Identity{}, nil, err
	}
	if string(s) != m.Subject {
		return Identity{}, nil, ErrUnsupported
	}
	return id, data, nil
}

// DecodeProto decodes m for subject s and unmarshals its payload into a new
// Protobuf message of type P.
func (s Subject) DecodeProto[T any, P messagePointer[T]](m Message) (Identity, P, error) {
	id, data, err := s.Decode(m)
	if err != nil {
		return Identity{}, nil, err
	}
	p := P(new(T))
	if proto.Unmarshal(data, p) != nil {
		return Identity{}, nil, ErrInvalid
	}
	return id, p, nil
}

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

// Valid reports whether s is a clean, concrete NATS subject without wildcards
// (* or >), leading/trailing dots, or empty segments.
func (s Subject) Valid() bool {
	v := string(s)
	return strict.CleanToken(v) && !strings.ContainsAny(v, "*>") &&
		!strings.HasPrefix(v, ".") && !strings.HasSuffix(v, ".") && !strings.Contains(v, "..")
}

// ValidID reports whether s is a canonical RFC 4122 UUIDv7 string.
func ValidID(s string) bool {
	id, ok := strict.ParseUUID(s)
	return ok && id[6]>>4 == 7 && id[8]>>6 == 2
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

func marshalPayload(payload proto.Message) ([]byte, error) {
	data, err := proto.Marshal(payload)
	if err != nil || data == nil {
		return nil, ErrInvalid
	}
	return data, nil
}

// EncodeProto marshals payload into Protobuf bytes and wraps it in a validated
// Envelope for subject s.
func (s Subject) EncodeProto(id string, o Occurrence, payload proto.Message) (Message, error) {
	data, err := marshalPayload(payload)
	if err != nil {
		return Message{}, err
	}
	return s.Encode(id, o, data)
}

// Encode validates s, UUIDv7 id, and Occurrence o, then marshals the resulting
// Envelope with raw payload data.
func (s Subject) Encode(id string, o Occurrence, data []byte) (Message, error) {
	e := &Envelope{
		Subject:     string(s),
		Id:          id,
		EntityId:    o.Entity,
		Revision:    o.Revision,
		OccurredAt:  timestamppb.New(o.OccurredAt),
		CausationId: o.CausationID,
		Payload:     data,
	}
	if !validEnvelope(e) {
		return Message{}, ErrInvalid
	}
	raw, err := proto.Marshal(e)
	if err != nil {
		return Message{}, ErrInvalid
	}
	return Message{Subject: string(s), Data: raw}, nil
}

// DigestHex returns the lowercase hexadecimal SHA-256 digest of the envelope bytes.
func (id Identity) DigestHex() string { return hex.EncodeToString(id.Digest[:]) }

// Decode unmarshals and validates a serialized Envelope, returning its Identity
// (with SHA-256 digest over data) and raw payload bytes.
func Decode(data []byte) (Identity, []byte, error) {
	var e Envelope
	if proto.Unmarshal(data, &e) != nil || !validEnvelope(&e) {
		return Identity{}, nil, ErrInvalid
	}
	return Identity{
		Subject:     e.GetSubject(),
		ID:          e.GetId(),
		Entity:      e.GetEntityId(),
		Revision:    e.GetRevision(),
		OccurredAt:  e.GetOccurredAt().AsTime(),
		CausationID: e.GetCausationId(),
		Digest:      sha256.Sum256(data),
	}, e.GetPayload(), nil
}

// Parse decodes and validates m's envelope and checks that the envelope subject
// matches m.Subject.
func Parse(m Message) (Identity, error) {
	id, _, err := Subject(m.Subject).Decode(m)
	return id, err
}

// Decode decodes m, verifying that the envelope subject equals m.Subject
// (otherwise ErrInvalid) and equals s (otherwise ErrUnsupported).
func (s Subject) Decode(m Message) (Identity, []byte, error) {
	id, data, err := Decode(m.Data)
	if err != nil || id.Subject != m.Subject {
		return Identity{}, nil, ErrInvalid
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

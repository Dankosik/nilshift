package event

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"
	"unicode"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrUnsupported = errors.New("unsupported event contract")
	ErrInvalid     = errors.New("invalid event")
)

type Message struct {
	Subject string
	Data    []byte
}

type Subject string

type Occurrence struct {
	Entity      string
	Revision    int64
	OccurredAt  time.Time
	CausationID string
}

type Identity struct {
	Occurrence
	Subject string
	ID      string
	Digest  [sha256.Size]byte
}

func (s Subject) Valid() bool {
	v := string(s)
	return v != "" && strict.CleanText(v) &&
		!strings.ContainsAny(v, "*>") && !strings.ContainsFunc(v, unicode.IsSpace) &&
		!strings.HasPrefix(v, ".") && !strings.HasSuffix(v, ".") && !strings.Contains(v, "..")
}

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

func (s Subject) EncodeProto(id string, o Occurrence, payload proto.Message) (Message, error) {
	data, err := marshalPayload(payload)
	if err != nil {
		return Message{}, err
	}
	return s.Encode(id, o, data)
}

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

func (id Identity) DigestHex() string { return hex.EncodeToString(id.Digest[:]) }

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

func Parse(m Message) (Identity, error) {
	id, _, err := Subject(m.Subject).Decode(m)
	return id, err
}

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

func (s Subject) DecodeProto[T any, P interface {
	*T
	proto.Message
}](m Message) (Identity, P, error) {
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

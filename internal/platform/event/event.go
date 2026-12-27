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

	"example.com/backend/internal/platform/event/gen/eventv1"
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

type Identity struct {
	Subject     string
	ID          string
	CausationID string
	Entity      string
	OccurredAt  time.Time
	Revision    int64
	Digest      [sha256.Size]byte
}

func (s Subject) Valid() bool {
	v := string(s)
	return v != "" && strict.CleanText(v) && !strings.ContainsAny(v, "*>") && !strings.Contains(v, "..") &&
		!strings.HasPrefix(v, ".") && !strings.HasSuffix(v, ".") && !strings.ContainsFunc(v, unicode.IsSpace)
}

func ValidID(s string) bool {
	id, ok := strict.ParseUUID(s)
	return ok && id[6]>>4 == 7 && id[8]>>6 == 2
}

func valid(e *eventv1.Event) bool {
	return Subject(e.GetSubject()).Valid() && ValidID(e.GetId()) && e.GetRevision() >= 0 &&
		e.GetEntityId() != "" && strict.CleanText(e.GetEntityId()) &&
		(e.GetCausationId() == "" || ValidID(e.GetCausationId()) && e.GetCausationId() != e.GetId()) &&
		e.GetOccurredAt().CheckValid() == nil && !e.GetOccurredAt().AsTime().IsZero()
}

func (s Subject) EncodeProto(id, entity string, revision int64, at time.Time, payload proto.Message) (Message, error) {
	data, err := proto.Marshal(payload)
	if err != nil || data == nil {
		return Message{}, ErrInvalid
	}
	return s.Encode(id, entity, revision, at, data)
}

func (s Subject) Encode(id, entity string, revision int64, at time.Time, data []byte) (Message, error) {
	return s.EncodeCaused(id, entity, revision, at, data, "")
}

func (s Subject) EncodeCaused(id, entity string, revision int64, at time.Time, data []byte, cause string) (Message, error) {
	e := &eventv1.Event{Id: id, Subject: string(s), EntityId: entity, Revision: revision, CausationId: cause, OccurredAt: timestamppb.New(at), Payload: data}
	if !valid(e) {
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
	var e eventv1.Event
	if proto.Unmarshal(data, &e) != nil || !valid(&e) {
		return Identity{}, nil, ErrInvalid
	}
	return Identity{
		Subject: e.GetSubject(), ID: e.GetId(), Entity: e.GetEntityId(), Revision: e.GetRevision(),
		CausationID: e.GetCausationId(), OccurredAt: e.GetOccurredAt().AsTime(), Digest: sha256.Sum256(data),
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

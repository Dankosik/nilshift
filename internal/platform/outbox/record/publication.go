package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/telemetry/correlation"
)

const (
	Kind  = "publish_event_v1"
	Queue = "publish"
)

var ErrInvalid = errors.New("publication_invalid")

type Recording struct {
	EventID       string
	JobID         int64
	BindingDigest [32]byte
}

func ScanRecording(row pgx.Row) (Recording, error) {
	var eventID string
	var jobID int64
	var digest []byte
	if err := row.Scan(&eventID, &jobID, &digest); err != nil {
		return Recording{}, err
	}
	return RestoreRecording(eventID, jobID, digest)
}

func RestoreRecording(eventID string, jobID int64, digest []byte) (Recording, error) {
	if len(digest) != sha256.Size {
		return Recording{}, ErrInvalid
	}
	return Recording{EventID: eventID, JobID: jobID, BindingDigest: [sha256.Size]byte(digest)}, nil
}

func (r Recording) Match(jobID int64, pub PublishEventV1) error {
	if jobID != r.JobID {
		return ErrInvalid
	}
	return r.matchPublication(pub)
}

func (r Recording) matchPublication(pub PublishEventV1) error {
	if r.JobID <= 0 || pub.EventID != r.EventID || pub.BindingDigest() != r.BindingDigest {
		return ErrInvalid
	}
	return nil
}

func (r Recording) Load(ctx context.Context, tx pgx.Tx) (PublishEventV1, error) {
	pub, err := r.load(ctx, tx)
	if err != nil {
		return PublishEventV1{}, err
	}
	if _, err := pub.Message(); err != nil {
		return PublishEventV1{}, err
	}
	return pub, nil
}

func (r Recording) LoadBound(ctx context.Context, tx pgx.Tx, binding event.Binding) (PublishEventV1, event.Identity, error) {
	pub, err := r.load(ctx, tx)
	if err != nil {
		return PublishEventV1{}, event.Identity{}, err
	}
	_, id, err := pub.BoundMessage(binding)
	if err != nil {
		return PublishEventV1{}, event.Identity{}, err
	}
	return pub, id, nil
}

func (r Recording) load(ctx context.Context, tx pgx.Tx) (PublishEventV1, error) {
	var kind, queue string
	var raw []byte
	err := tx.QueryRow(ctx, "SELECT kind, queue, args FROM app.river_job WHERE id=$1", r.JobID).Scan(&kind, &queue, &raw)
	if err != nil {
		return PublishEventV1{}, err
	}
	var pub PublishEventV1
	if kind != Kind || queue != Queue || json.Unmarshal(raw, &pub) != nil || r.matchPublication(pub) != nil {
		return PublishEventV1{}, ErrInvalid
	}
	return pub, nil
}

type PublishEventV1 struct {
	EnvelopeVersion     int                 `json:"envelope_version"`
	Destination         string              `json:"destination"`
	EventID             string              `json:"event_id"`
	Subject             string              `json:"subject"`
	ImmutableAttributes map[string][]string `json:"immutable_attributes"`
	PayloadBase64       string              `json:"payload_base64"`
	PayloadSHA256       string              `json:"payload_sha256"`
	ApprovedTraceparent string              `json:"approved_traceparent,omitempty"`
}

func (PublishEventV1) Kind() string { return Kind }

func (PublishEventV1) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

func New(destination string, msg event.Message) (PublishEventV1, error) {
	return newPublication(destination, msg, event.Parse)
}

func newPublication(destination string, msg event.Message, parse func(event.Message) (event.Identity, error)) (PublishEventV1, error) {
	id, err := parse(msg)
	if err != nil {
		return PublishEventV1{}, ErrInvalid
	}
	if !ValidDestination(destination) || !producerHeaders(msg.Header, id.ID) {
		return PublishEventV1{}, ErrInvalid
	}
	headers := make(map[string][]string, len(msg.Header))
	var traceparent string
	for key, values := range msg.Header {
		if key == "traceparent" {
			traceparent = values[0]
			continue
		}
		headers[key] = slices.Clone(values)
	}
	return PublishEventV1{
		EnvelopeVersion:     1,
		Destination:         destination,
		EventID:             id.ID,
		Subject:             msg.Subject,
		ImmutableAttributes: headers,
		PayloadBase64:       base64.StdEncoding.EncodeToString(msg.Data),
		PayloadSHA256:       id.SHA256,
		ApprovedTraceparent: traceparent,
	}, nil
}

func ValidDestination(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, ".*>/\\") &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

func producerHeaders(h map[string][]string, id string) bool {
	for key := range h {
		if !strings.HasPrefix(key, "ce-") && key != "Nats-Msg-Id" && key != "traceparent" {
			return false
		}
	}
	return len(h["ce-id"]) == 1 && h["ce-id"][0] == id
}

func (pub PublishEventV1) BindingDigest() [32]byte {
	canonical := pub
	canonical.ApprovedTraceparent = ""
	h := sha256.New()
	_ = json.MarshalWrite(h, &canonical, //nolint:errchkjson // PublishEventV1 contains only JSON-serializable fields
		json.Deterministic(true),
		json.FormatNilMapAsNull(true),
		json.FormatNilSliceAsNull(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
		jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true),
	)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

func (pub PublishEventV1) Message() (event.Message, error) {
	msg, _, err := pub.message(event.Parse)
	return msg, err
}

func (pub PublishEventV1) BoundMessage(binding event.Binding) (event.Message, event.Identity, error) {
	return pub.message(binding.Parse)
}

func (pub PublishEventV1) message(parse func(event.Message) (event.Identity, error)) (event.Message, event.Identity, error) {
	if pub.EnvelopeVersion != 1 || !ValidDestination(pub.Destination) {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	data, err := base64.StdEncoding.Strict().DecodeString(pub.PayloadBase64)
	if err != nil || strings.ContainsAny(pub.PayloadBase64, "\r\n") {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	headers := make(map[string][]string, len(pub.ImmutableAttributes)+1)
	for key, values := range pub.ImmutableAttributes {
		if strict.EqualFoldASCII(key, "traceparent") {
			return event.Message{}, event.Identity{}, ErrInvalid
		}
		headers[key] = slices.Clone(values)
	}
	if pub.ApprovedTraceparent != "" {
		headers["traceparent"] = []string{pub.ApprovedTraceparent}
	}
	msg := event.Message{Subject: pub.Subject, Header: headers, Data: data}
	id, err := parse(msg)
	if err != nil || id.ID != pub.EventID || id.SHA256 != pub.PayloadSHA256 || !producerHeaders(headers, id.ID) {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	return msg, id, nil
}

func Record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message) (Recording, error) {
	return record(ctx, tx, client, destination, msg, event.Parse)
}

func RecordBound(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message, binding event.Binding) (Recording, error) {
	return record(ctx, tx, client, destination, msg, binding.Parse)
}

func record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message, parse func(event.Message) (event.Identity, error)) (Recording, error) {
	if tx == nil || client == nil {
		return Recording{}, ErrInvalid
	}
	pub, err := newPublication(destination, msg, parse)
	if err != nil {
		return Recording{}, err
	}
	if pub.ApprovedTraceparent == "" {
		pub.ApprovedTraceparent = correlation.Traceparent(ctx)
	}
	result, err := client.InsertTx(ctx, tx, pub, nil)
	if err != nil {
		return Recording{}, err
	}
	return Recording{EventID: pub.EventID, JobID: result.Job.ID, BindingDigest: pub.BindingDigest()}, nil
}

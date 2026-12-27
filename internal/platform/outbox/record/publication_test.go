package outbox_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func TestPublicationMessage(t *testing.T) {
	binding := event.Binding{
		Subject: "records.created.v1",
		Source:  "urn:example:records",
		Type:    "example.records.created.v1",
		Schema:  "urn:example:records:created:v1",
	}
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	const parent = "00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01"
	body := []byte{8, 1}
	message, err := binding.Encode(id, id, 1, time.Date(2026, 12, 21, 1, 2, 3, 123456000, time.UTC), bytes.Clone(body))
	if err != nil {
		t.Fatal(err)
	}
	message.Header["traceparent"] = []string{parent}
	identity, err := binding.Parse(message)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("RECORDS", message)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.Record(t.Context(), nil, nil, "RECORDS", message); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("missing transaction and inserter returned %v", err)
	}
	message.Header["ce-subject"][0] = "changed"
	message.Header["traceparent"][0] = ""
	message.Data[0] = 0

	for _, decode := range []func() (event.Message, error){
		pub.Message,
		func() (event.Message, error) {
			got, gotID, err := pub.BoundMessage(binding)
			if err == nil && gotID != identity {
				t.Fatalf("identity %+v, want %+v", gotID, identity)
			}
			return got, err
		},
	} {
		got, err := decode()
		if err != nil || !bytes.Equal(got.Data, body) || got.Traceparent() != parent || got.Header["ce-subject"][0] != id {
			t.Fatalf("publication changed %+v, error %v", got, err)
		}
		got.Header["ce-subject"][0] = "changed again"
		got.Data[0] = 0
	}
	if pub.ImmutableAttributes["ce-subject"][0] != id {
		t.Fatal("returned message modified the publication")
	}

	wrong := binding
	wrong.Type = "example.records.amended.v1"
	if _, _, err := pub.BoundMessage(wrong); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong binding returned %v", err)
	}
	pub.PayloadSHA256 = "stale"
	if _, _, err := pub.BoundMessage(binding); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong payload hash returned %v", err)
	}
}

func TestRetainedPublication(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "publish_event_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pub outbox.PublishEventV1
	if err := json.Unmarshal(raw, &pub); err != nil {
		t.Fatal(err)
	}
	msg, err := pub.Message()
	if err != nil {
		t.Fatal(err)
	}
	const eventID = "019b9523-d718-7871-9e50-8abedb47bcb7"
	const body = "\x0a\x24019b9523-bb75-7370-be43-7d3fe8c3ae37\x12\x24019b9523-d560-7231-bfb1-c51e4fb513f5\x18\x02\x20\x64\x2a\x03USD\x30\x07"
	if pub.Kind() != "publish_event_v1" || pub.Destination != "ORDERS" || pub.EventID != eventID ||
		msg.Subject != "orders.drafted.v1" || string(msg.Data) != body || msg.Header["ce-id"][0] != eventID ||
		msg.Header["Nats-Msg-Id"][0] != eventID || msg.Header["ce-time"][0] != "2026-12-20T12:30:45.123456789Z" ||
		msg.Traceparent() != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatal("retained job no longer produces the original publication")
	}
	binding := pub.BindingDigest()
	if hex.EncodeToString(binding[:]) != "5bcf346c2f5a5fe2d6eec696c5cc4f901c096fae0027543ce6f7de9b1fd8e34b" {
		t.Fatal("stored decision no longer matches")
	}
	same, err := outbox.New("ORDERS", msg)
	if err != nil || !reflect.DeepEqual(same, pub) {
		t.Fatal("writer changed the persisted attributes")
	}
	changed, err := outbox.New("ORDERS_NEXT", msg)
	if err != nil || changed.BindingDigest() == binding || pub.Destination != "ORDERS" {
		t.Fatal("destination change was not isolated to new work")
	}
	recorded := outbox.Recording{EventID: eventID, JobID: 42, BindingDigest: binding}
	if err := recorded.Match(42, pub); err != nil {
		t.Fatal(err)
	}
	if err := recorded.Match(43, pub); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("replacement job returned %v", err)
	}
	if err := recorded.Match(42, changed); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("changed destination returned %v", err)
	}
	recorded.EventID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	if err := recorded.Match(42, pub); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("different fact returned %v", err)
	}
	delete(msg.Header, "traceparent")
	withoutTrace, err := outbox.New("ORDERS", msg)
	if err != nil || withoutTrace.BindingDigest() != binding {
		t.Fatal("tracing changed the publication identity")
	}
	msg.Header["ce-time"][0] = "2026-12-20T12:30:45.123456Z"
	changedTime, err := outbox.New("ORDERS", msg)
	if err != nil || changedTime.BindingDigest() == binding || same.BindingDigest() != binding || pub.BindingDigest() != binding {
		t.Fatal("timestamp change was lost or altered the saved obligation")
	}
	for name, mutate := range map[string]func(*outbox.PublishEventV1){
		"version":        func(p *outbox.PublishEventV1) { p.EnvelopeVersion++ },
		"destination":    func(p *outbox.PublishEventV1) { p.Destination = ">*" },
		"identity":       func(p *outbox.PublishEventV1) { p.EventID = "" },
		"digest":         func(p *outbox.PublishEventV1) { p.PayloadSHA256 = "" },
		"payload":        func(p *outbox.PublishEventV1) { p.PayloadBase64 = "YQ==" },
		"malformed":      func(p *outbox.PublishEventV1) { p.PayloadBase64 += "\n" },
		"duplicate":      func(p *outbox.PublishEventV1) { p.ImmutableAttributes["Ce-Id"] = []string{eventID} },
		"routing_header": func(p *outbox.PublishEventV1) { p.ImmutableAttributes["Nats-Expected-Stream"] = []string{"OTHER"} },
		"trace":          func(p *outbox.PublishEventV1) { p.ApprovedTraceparent = "bogus" },
	} {
		t.Run(name, func(t *testing.T) {
			var bad outbox.PublishEventV1
			if err := json.Unmarshal(raw, &bad); err != nil {
				t.Fatal(err)
			}
			mutate(&bad)
			if _, err := bad.Message(); !errors.Is(err, outbox.ErrInvalid) {
				t.Fatalf("invalid job returned %v", err)
			}
		})
	}
}

func TestRestoreRecording(t *testing.T) {
	const eventID = "019b9523-d718-7871-9e50-8abedb47bcb7"
	const jobID = 42
	binding := [32]byte{0: 0x5b, 31: 0x4b}
	digest := bytes.Clone(binding[:])
	recording, err := outbox.RestoreRecording(eventID, jobID, digest)
	digest[0] = 0
	want := outbox.Recording{EventID: eventID, JobID: jobID, BindingDigest: binding}
	if err != nil || recording != want {
		t.Fatalf("restored recording %+v, error %v, want %+v", recording, err, want)
	}
	for _, length := range []int{31, 33} {
		recording, err := outbox.RestoreRecording(eventID, jobID, make([]byte, length))
		if !errors.Is(err, outbox.ErrInvalid) || recording != (outbox.Recording{}) {
			t.Fatalf("restored %d-byte digest as %+v, error %v", length, recording, err)
		}
	}
}

func BenchmarkPublicationBinding(b *testing.B) {
	binding := event.Binding{
		Subject: "records.created.v1",
		Source:  "urn:example:records",
		Type:    "example.records.created.v1",
		Schema:  "urn:example:records:created:v1",
	}
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	for _, size := range []int{128, 4096, 65536} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			msg, err := binding.Encode(id, id, 1, time.Now().UTC(), make([]byte, size))
			if err != nil {
				b.Fatal(err)
			}
			pub, err := outbox.New("RECORDS", msg)
			if err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				pub.BindingDigest()
			}
		})
	}
}

func TestBindingEdgeCases(t *testing.T) {
	invalidA := outbox.PublishEventV1{
		EnvelopeVersion: 1,
		Destination:     "PROJECTIONS",
		EventID:         "id-1",
		Subject:         "projection.applied.v1",
		PayloadBase64:   "\xff",
		PayloadSHA256:   "sha-a",
	}
	invalidB := invalidA
	invalidB.PayloadSHA256 = "sha-b"
	hashA, hashB := invalidA.BindingDigest(), invalidB.BindingDigest()
	wantInvalidA := sha256.Sum256([]byte("{\"envelope_version\":1,\"destination\":\"PROJECTIONS\",\"event_id\":\"id-1\",\"subject\":\"projection.applied.v1\",\"immutable_attributes\":null,\"payload_base64\":\"\ufffd\",\"payload_sha256\":\"sha-a\"}"))
	if hashA != wantInvalidA || hashA == hashB {
		t.Fatalf("invalid UTF-8 binding truncated or collided: a=%x want=%x b=%x", hashA, wantInvalidA, hashB)
	}

	mangledA := outbox.PublishEventV1{
		EnvelopeVersion: 1,
		Destination:     "PROJECTIONS",
		EventID:         "id-2",
		Subject:         "projection.applied.v1",
		ImmutableAttributes: map[string][]string{
			"\x80": {"1"},
			"\x81": {"2"},
		},
		PayloadSHA256: "sha-a",
	}
	mangledB := mangledA
	mangledB.PayloadSHA256 = "sha-b"
	mangledHashA, mangledHashB := mangledA.BindingDigest(), mangledB.BindingDigest()
	if mangledHashA == mangledHashB || mangledHashA != mangledA.BindingDigest() {
		t.Fatalf("mangled UTF-8 map keys truncated or nondeterministic: a=%x b=%x", mangledHashA, mangledHashB)
	}

	nilMap := outbox.PublishEventV1{Destination: "D", ImmutableAttributes: nil}
	emptyMap := outbox.PublishEventV1{Destination: "D", ImmutableAttributes: map[string][]string{}}
	if nilMap.BindingDigest() == emptyMap.BindingDigest() {
		t.Fatal("nil map and empty map produced identical bindings")
	}

	nilSlice := outbox.PublishEventV1{Destination: "D", ImmutableAttributes: map[string][]string{"k": nil}}
	emptySlice := outbox.PublishEventV1{Destination: "D", ImmutableAttributes: map[string][]string{"k": {}}}
	if nilSlice.BindingDigest() == emptySlice.BindingDigest() {
		t.Fatal("nil slice and empty slice produced identical bindings")
	}

	escaped := outbox.PublishEventV1{
		Destination:   "D",
		Subject:       "a<b>c&d\u2028\u2029",
		PayloadBase64: "YQ==",
	}
	wantEscaped := sha256.Sum256([]byte(`{"envelope_version":0,"destination":"D","event_id":"","subject":"a\u003cb\u003ec\u0026d\u2028\u2029","immutable_attributes":null,"payload_base64":"YQ==","payload_sha256":""}`))
	if got := escaped.BindingDigest(); got != wantEscaped {
		t.Fatalf("HTML/JS escaped binding = %x, want %x", got, wantEscaped)
	}
}

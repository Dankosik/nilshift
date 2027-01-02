package idempotency

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
)

// JSON defines the versioned JSON encoding and strict decoding contract for
// typed receipt intents I and responses T.
type JSON[I, T any] struct {
	// ComparisonVersion must be positive and match stored receipts on DecodeIntent.
	ComparisonVersion int
	// ResponseVersion must be positive and match stored receipts on DecodeResponse.
	ResponseVersion int
	// HTTPStatus must be a 2xx status code and match stored receipts on DecodeResponse.
	HTTPStatus int
}

var errFormat = errors.New("invalid idempotency receipt format")

// Validate reports an error if versions are non-positive or HTTPStatus is outside 200..299.
func (f JSON[I, T]) Validate() error {
	if f.ComparisonVersion <= 0 || f.ResponseVersion <= 0 || f.HTTPStatus < 200 || f.HTTPStatus > 299 {
		return errFormat
	}
	return nil
}

// Encode marshals intent and response into a Receipt, rejecting invalid format
// settings or JSON null values.
func (f JSON[I, T]) Encode(intent I, response T) (Receipt, error) {
	if err := f.Validate(); err != nil {
		return Receipt{}, err
	}
	rawIntent, err := marshalNonNull(intent)
	if err != nil {
		return Receipt{}, err
	}
	rawResponse, err := marshalNonNull(response)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{
		ComparisonVersion: f.ComparisonVersion,
		Intent:            rawIntent,
		ResponseVersion:   f.ResponseVersion,
		HTTPStatus:        f.HTTPStatus,
		Response:          rawResponse,
	}, nil
}

// DecodeResponse strictly decodes saved.Response into T, rejecting unknown JSON
// members, JSON null, or version/status mismatches with ErrUnresolved.
func (f JSON[I, T]) DecodeResponse(saved Receipt) (T, error) {
	var zero T
	if f.Validate() != nil || saved.ResponseVersion != f.ResponseVersion || saved.HTTPStatus != f.HTTPStatus {
		return zero, ErrUnresolved
	}
	return decode[T](saved.Response)
}

// DecodeIntent strictly decodes saved.Intent into I, rejecting unknown JSON
// members, JSON null, or ComparisonVersion mismatches with ErrUnresolved.
func (f JSON[I, T]) DecodeIntent(saved Receipt) (I, error) {
	var zero I
	if f.Validate() != nil || saved.ComparisonVersion != f.ComparisonVersion {
		return zero, ErrUnresolved
	}
	return decode[I](saved.Intent)
}

// Replay verifies a saved JSON receipt in fail-closed security order: decode
// saved.Response, call authorize to load authoritative state and recheck caller
// access before inspecting incoming intent, decode saved.Intent, confirm
// authoritative consistency (returning ErrUnresolved on failure), and compare
// against incoming intent via matchIncoming (returning ErrMismatch on difference).
func (f JSON[I, T]) Replay(
	saved Receipt,
	authorize func(T) (matchAuthoritative func(I) bool, err error),
	matchIncoming func(I) bool,
) (T, error) {
	var zero T
	if authorize == nil || matchIncoming == nil {
		return zero, ErrUnresolved
	}
	savedResponse, err := f.DecodeResponse(saved)
	if err != nil {
		return zero, err
	}
	matchAuthoritative, err := authorize(savedResponse)
	if err != nil {
		return zero, err
	}
	if matchAuthoritative == nil {
		return zero, ErrUnresolved
	}
	savedIntent, err := f.DecodeIntent(saved)
	if err != nil {
		return zero, err
	}
	if !matchAuthoritative(savedIntent) {
		return zero, ErrUnresolved
	}
	if !matchIncoming(savedIntent) {
		return zero, ErrMismatch
	}
	return savedResponse, nil
}

func marshalNonNull(v any) (jsontext.Value, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if jsontext.Value(raw).Kind() == jsontext.KindNull {
		return nil, errFormat
	}
	return jsontext.Value(raw), nil
}

func decode[T any](raw jsontext.Value) (T, error) {
	var value T
	if raw.Kind() == jsontext.KindNull {
		return value, ErrUnresolved
	}
	if err := json.Unmarshal(raw, &value, json.RejectUnknownMembers(true)); err != nil {
		var zero T
		return zero, ErrUnresolved
	}
	return value, nil
}

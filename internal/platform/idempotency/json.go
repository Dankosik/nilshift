package idempotency

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
)

type JSON[I, T any] struct {
	ComparisonVersion int
	ResponseVersion   int
	HTTPStatus        int
}

var errFormat = errors.New("invalid idempotency receipt format")

func (f JSON[I, T]) Validate() error {
	if f.ComparisonVersion <= 0 || f.ResponseVersion <= 0 || f.HTTPStatus < 200 || f.HTTPStatus > 299 {
		return errFormat
	}
	return nil
}

func (f JSON[I, T]) Encode(intent I, response T) (Receipt, error) {
	if err := f.Validate(); err != nil {
		return Receipt{}, err
	}
	rawIntent, err := json.Marshal(intent)
	if err != nil {
		return Receipt{}, err
	}
	rawResponse, err := json.Marshal(response)
	if err != nil {
		return Receipt{}, err
	}
	if jsontext.Value(rawIntent).Kind() == jsontext.KindNull || jsontext.Value(rawResponse).Kind() == jsontext.KindNull {
		return Receipt{}, errFormat
	}
	return Receipt{ComparisonVersion: f.ComparisonVersion, Intent: rawIntent, ResponseVersion: f.ResponseVersion, HTTPStatus: f.HTTPStatus, Response: rawResponse}, nil
}

func (f JSON[I, T]) DecodeResponse(saved Receipt) (T, error) {
	if f.Validate() != nil || saved.ResponseVersion != f.ResponseVersion || saved.HTTPStatus != f.HTTPStatus {
		var zero T
		return zero, ErrUnresolved
	}
	return decode[T](saved.Response)
}

func (f JSON[I, T]) DecodeIntent(saved Receipt) (I, error) {
	if f.Validate() != nil || saved.ComparisonVersion != f.ComparisonVersion {
		var zero I
		return zero, ErrUnresolved
	}
	return decode[I](saved.Intent)
}

func decode[T any](raw jsontext.Value) (T, error) {
	var value T
	if raw.Kind() == jsontext.KindNull || json.Unmarshal(raw, &value, json.RejectUnknownMembers(true)) != nil {
		var zero T
		return zero, ErrUnresolved
	}
	return value, nil
}

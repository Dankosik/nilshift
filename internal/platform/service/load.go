package service

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v3"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/service/configerr"
)

const maxConfigBytes = 1 << 20

var errConfigInput = configerr.New("config")

func Load[T any](file string) (T, error) {
	var zero T
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		return zero, fmt.Errorf("expected a configuration struct: %w", configerr.ErrAssembly)
	}
	if ext := strings.ToLower(filepath.Ext(file)); ext != ".yaml" && ext != ".yml" {
		return zero, errConfigInput.WithReason(configerr.Unsupported)
	}
	data, err := regfile.Read(file, maxConfigBytes)
	if err != nil {
		reason := configerr.Unreadable
		if errors.Is(err, regfile.ErrNotRegular) {
			reason = "not_regular"
		} else if errors.Is(err, regfile.ErrTooLarge) {
			reason = "too_large"
		}
		return zero, fmt.Errorf("%w: %w", errConfigInput.WithReason(reason), err)
	}
	var cfg T
	if err := decodeStrictMapping(data, &cfg); err != nil {
		return zero, err
	}
	if v, ok := any(&cfg).(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return zero, configerr.Validation(err)
		}
	}
	return cfg, nil
}

func decodeStrictMapping(data []byte, target any) error {
	docDec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := docDec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return errConfigInput.WithReason("syntax")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 ||
		doc.Content[0].Kind != yaml.MappingNode || len(doc.Content[0].Content) == 0 {
		return errConfigInput.WithReason("expected_nonempty_mapping")
	}
	if err := docDec.Decode(new(yaml.Node)); err == nil {
		return errConfigInput.WithReason("multiple_documents")
	} else if !errors.Is(err, io.EOF) {
		return errConfigInput.WithReason("syntax")
	}
	if err := validateMappingKeys(doc.Content[0]); err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(target); err != nil {
		return errConfigInput.WithReason("schema")
	}
	return nil
}

func validateMappingKeys(n *yaml.Node) error {
	switch n.Kind {
	case yaml.SequenceNode:
		for _, child := range n.Content {
			if err := validateMappingKeys(child); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		seen := make(map[string]struct{}, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			line := k.Line
			if k.Kind == yaml.AliasNode && k.Alias != nil {
				k = k.Alias
			}
			if k.Value == "<<" {
				return errConfigInput.AtLine("merge_key", line)
			}
			if k.Kind != yaml.ScalarNode || k.ShortTag() != "!!str" {
				return errConfigInput.AtLine("non_string_key", line)
			}
			if _, dup := seen[k.Value]; dup {
				return errConfigInput.AtLine("duplicate_key", line)
			}
			seen[k.Value] = struct{}{}
			if err := validateMappingKeys(n.Content[i+1]); err != nil {
				return err
			}
		}
	default:
	}
	return nil
}

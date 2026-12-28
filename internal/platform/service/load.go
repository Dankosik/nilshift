package service

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v4"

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
	if err := ValidateConfig(&cfg); err != nil {
		return zero, err
	}
	return cfg, nil
}

func ValidateConfig[T any](cfg *T) error {
	if cfg == nil || reflect.TypeFor[T]().Kind() != reflect.Struct {
		return configerr.ErrAssembly
	}
	if v, ok := any(cfg).(interface{ Validate() error }); ok {
		return configerr.Validation(v.Validate())
	}
	return nil
}

func decodeStrictMapping(data []byte, target any) error {
	var doc yaml.Node
	if err := yaml.Load(data, &doc); err != nil {
		return errConfigInput.WithReason("invalid_document")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 ||
		doc.Content[0].Kind != yaml.MappingNode || len(doc.Content[0].Content) == 0 {
		return errConfigInput.WithReason("expected_nonempty_mapping")
	}
	if err := validateMappingKeys(doc.Content[0]); err != nil {
		return err
	}
	if err := doc.Load(target, yaml.WithKnownFields()); err != nil {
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

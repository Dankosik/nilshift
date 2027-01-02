package service

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"

	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/regfile"
)

const maxConfigBytes = 1 << 20

var errConfigInput = configerr.New("config")

// Load reads a regular .yaml or .yml file up to 1 MiB, strictly decodes a
// non-empty exact-case YAML mapping into struct T (rejecting unknown fields,
// duplicate keys, merge keys, and non-string keys), and runs ValidateConfig.
//
// Returns configerr.ErrAssembly if T is not a struct, or errors matching
// configerr.ErrInvalid on unsupported extensions, unreadable files, schema
// violations, or failed validation.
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
		return zero, errConfigInput.File("", err, nil)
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

// ValidateConfig invokes cfg.Validate() if *T implements interface{ Validate() error }
// and wraps any failure with configerr.Validation. Returns configerr.ErrAssembly
// if cfg is nil or T is not a struct.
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
		return configerr.Validation(errors.Join(errConfigInput.WithReason("invalid_document"), err))
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode || len(root.Content) == 0 {
		return errConfigInput.WithReason("expected_nonempty_mapping")
	}
	if err := validateMappingKeys(root); err != nil {
		return err
	}
	if err := doc.Load(target, yaml.WithKnownFields()); err != nil {
		if first, ok := errors.AsType[*yaml.LoadError](err); ok && errors.Is(first, configerr.ErrInvalid) {
			return configerr.Validation(errors.Join(first.Unwrap(), errConfigInput, err))
		}
		return configerr.Validation(errors.Join(errConfigInput.WithReason("schema"), err))
	}
	return nil
}

func validateMappingKeys(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		for _, child := range node.Content {
			if err := validateMappingKeys(child); err != nil {
				return err
			}
		}
		return nil
	}

	seen := make(map[string]bool, len(node.Content)/2)
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		line := key.Line
		if key.Alias != nil {
			key = key.Alias
		}
		switch {
		case key.Value == "<<":
			return errConfigInput.AtLine("merge_key", line)
		case key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str":
			return errConfigInput.AtLine("non_string_key", line)
		case seen[key.Value]:
			return errConfigInput.AtLine("duplicate_key", line)
		}
		seen[key.Value] = true
		if err := validateMappingKeys(value); err != nil {
			return err
		}
	}
	return nil
}

package service

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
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

type configValidator interface {
	Validate() error
}

type visitKey struct {
	typ reflect.Type
	ptr uintptr
}

// ValidateConfig recursively validates all anonymous embedded struct fields of
// cfg (depth-first, inner-to-outer) that implement interface{ Validate() error }
// and then invokes cfg's own Validate method when declared, wrapping any
// failure with configerr.Validation. Returns configerr.ErrAssembly if cfg is
// nil, T is not a struct, or an unexported embedded validator is shadowed or
// ambiguous.
func ValidateConfig[T any](cfg *T) error {
	if cfg == nil || reflect.TypeFor[T]().Kind() != reflect.Struct {
		return configerr.ErrAssembly
	}
	rv := reflect.ValueOf(cfg)
	visited := map[visitKey]struct{}{
		{typ: rv.Type(), ptr: rv.Pointer()}: {},
	}
	return validateStruct(rv.Elem(), visited)
}

func validateStruct(v reflect.Value, visited map[visitKey]struct{}) error {
	t := v.Type()
	unexportedValidators := 0
	exportedValidators := 0
	for i := range v.NumField() {
		sf := t.Field(i)
		if !sf.Anonymous {
			continue
		}
		expCount, unexpCount, err := validateEmbeddedField(sf, v.Field(i), visited)
		if err != nil {
			return err
		}
		exportedValidators += expCount
		unexportedValidators += unexpCount
	}
	declared := declaresValidate(t)
	if unexportedValidators > 0 {
		if unexportedValidators != 1 || exportedValidators != 0 || declared || !v.CanAddr() || !v.CanInterface() {
			return fmt.Errorf("unexported embedded config validator must be exported: %w", configerr.ErrAssembly)
		}
		val, ok := reflect.TypeAssert[configValidator](v.Addr())
		if !ok {
			return fmt.Errorf("unexported embedded config validator must be exported: %w", configerr.ErrAssembly)
		}
		return configerr.Validation(val.Validate())
	}
	if !declared || !v.CanAddr() || !v.CanInterface() {
		return nil
	}
	val, ok := reflect.TypeAssert[configValidator](v.Addr())
	if !ok {
		return nil
	}
	return configerr.Validation(val.Validate())
}

func validateEmbeddedField(sf reflect.StructField, fv reflect.Value, visited map[visitKey]struct{}) (exportedValidators, unexportedValidators int, err error) {
	switch sf.Type.Kind() {
	case reflect.Struct:
		count := countEmbeddedValidators(sf.Type, map[reflect.Type]bool{})
		if !fv.CanInterface() {
			return 0, count, nil
		}
		return count, 0, validateStruct(fv, visited)
	case reflect.Pointer:
		if sf.Type.Elem().Kind() != reflect.Struct || fv.IsNil() {
			return 0, 0, nil
		}
		key := visitKey{typ: sf.Type, ptr: fv.Pointer()}
		if _, seen := visited[key]; seen {
			return 0, 0, nil
		}
		visited[key] = struct{}{}
		count := countEmbeddedValidators(sf.Type, map[reflect.Type]bool{})
		if !fv.CanInterface() {
			return 0, count, nil
		}
		return count, 0, validateStruct(fv.Elem(), visited)
	case reflect.Interface:
		if fv.IsNil() {
			return 0, 0, nil
		}
		count := countEmbeddedValidators(sf.Type, map[reflect.Type]bool{})
		if !fv.CanInterface() {
			return 0, count, nil
		}
		if inner, ok := reflect.TypeAssert[configValidator](fv); ok {
			return 1, 0, configerr.Validation(inner.Validate())
		}
		return 0, 0, nil
	default:
		return 0, 0, nil
	}
}

func countEmbeddedValidators(t reflect.Type, seen map[reflect.Type]bool) int {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if seen[t] {
		return 0
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Interface:
		if t.Implements(reflect.TypeFor[configValidator]()) {
			return 1
		}
		return 0
	case reflect.Struct:
		count := 0
		if declaresValidate(t) {
			count++
		}
		for sf := range t.Fields() {
			if !sf.Anonymous {
				continue
			}
			count += countEmbeddedValidators(sf.Type, seen)
		}
		return count
	default:
		return 0
	}
}

func declaresValidate(t reflect.Type) bool {
	if m, ok := t.MethodByName("Validate"); ok && !isAutogenerated(m) {
		return true
	}
	if m, ok := reflect.PointerTo(t).MethodByName("Validate"); ok && !isAutogenerated(m) {
		return true
	}
	return false
}

func isAutogenerated(m reflect.Method) bool {
	fn := runtime.FuncForPC(m.Func.Pointer())
	if fn == nil {
		return false
	}
	file, _ := fn.FileLine(m.Func.Pointer())
	return file == "<autogenerated>"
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

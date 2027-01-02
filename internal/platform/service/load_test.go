package service

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service/configerr"
)

type trackedBase struct {
	Valid bool `yaml:"Valid"`
	Order *[]string
}

func (b trackedBase) Validate() error {
	if b.Order != nil {
		*b.Order = append(*b.Order, "base")
	}
	if !b.Valid {
		return configerr.New("base").Field("Valid", configerr.Invalid)
	}
	return nil
}

type ExportedBaseA struct {
	ValidA bool `yaml:"ValidA"`
	Order  *[]string
}

func (a ExportedBaseA) Validate() error {
	if a.Order != nil {
		*a.Order = append(*a.Order, "base_a")
	}
	if !a.ValidA {
		return configerr.New("base_a").Field("ValidA", configerr.Invalid)
	}
	return nil
}

type ExportedBaseB struct {
	ValidB bool `yaml:"ValidB"`
	Order  *[]string
}

func (b *ExportedBaseB) Validate() error {
	if b.Order != nil {
		*b.Order = append(*b.Order, "base_b")
	}
	if !b.ValidB {
		return configerr.New("base_b").Field("ValidB", configerr.Invalid)
	}
	return nil
}

type shadowedProduct struct {
	ExportedBaseA `yaml:",inline"`
	Name          string `yaml:"Name"`
	Order         *[]string
}

func (p shadowedProduct) Validate() error {
	if p.Order != nil {
		*p.Order = append(*p.Order, "product")
	}
	if p.Name == "" {
		return configerr.New("product").Field("Name", configerr.Required)
	}
	return nil
}

type shadowedPtrProduct struct {
	ExportedBaseB `yaml:",inline"`
	Name          string `yaml:"Name"`
	Order         *[]string
}

func (p *shadowedPtrProduct) Validate() error {
	if p.Order != nil {
		*p.Order = append(*p.Order, "ptr_product")
	}
	if p.Name == "" {
		return configerr.New("ptr_product").Field("Name", configerr.Required)
	}
	return nil
}

type dualBaseNoOuter struct {
	ExportedBaseA `yaml:",inline"`
	ExportedBaseB `yaml:",inline"`
}

type dualBaseWithOuter struct {
	ExportedBaseA `yaml:",inline"`
	ExportedBaseB `yaml:",inline"`
	Name          string `yaml:"Name"`
	Order         *[]string
}

func (d dualBaseWithOuter) Validate() error {
	if d.Order != nil {
		*d.Order = append(*d.Order, "dual_outer")
	}
	if d.Name == "" {
		return configerr.New("dual_outer").Field("Name", configerr.Required)
	}
	return nil
}

type MidPromoted struct {
	ExportedBaseA `yaml:",inline"`
}

type outerPromotedOnly struct {
	MidPromoted `yaml:",inline"`
}

type outerOverMid struct {
	MidPromoted `yaml:",inline"`
	Name        string `yaml:"Name"`
	Order       *[]string
}

func (o outerOverMid) Validate() error {
	if o.Order != nil {
		*o.Order = append(*o.Order, "outer_over_mid")
	}
	if o.Name == "" {
		return configerr.New("outer_over_mid").Field("Name", configerr.Required)
	}
	return nil
}

type embeddedPtrConfig struct {
	*ExportedBaseA
	Name  string
	Order *[]string
}

func (e embeddedPtrConfig) Validate() error {
	if e.Order != nil {
		*e.Order = append(*e.Order, "embedded_ptr_outer")
	}
	if e.Name == "" {
		return configerr.New("embedded_ptr_outer").Field("Name", configerr.Required)
	}
	return nil
}

type genericOuter[T any] struct {
	ExportedBaseA `yaml:",inline"`
	Extra         T
	Order         *[]string
}

func (g genericOuter[T]) Validate() error {
	if g.Order != nil {
		*g.Order = append(*g.Order, "generic_outer")
	}
	return nil
}

type unexportedEmbeddedPromoted struct {
	trackedBase
}

type serverProductConfig struct {
	Server `yaml:",inline"`
	Tenant string `yaml:"Tenant"`
}

func (c serverProductConfig) Validate() error {
	if c.Tenant == "" {
		return configerr.New("product").Field("Tenant", configerr.Required)
	}
	return nil
}

func TestValidateConfigRunsShadowedEmbeddedValidators(t *testing.T) {
	t.Run("value_base_shadowed_by_outer", func(t *testing.T) {
		var order []string
		cfg := shadowedProduct{
			ExportedBaseA: ExportedBaseA{ValidA: false, Order: &order},
			Name:          "ok",
			Order:         &order,
		}
		err := ValidateConfig(&cfg)
		d, ok := configerr.Details(err)
		if !ok || d.Component != "base_a" || d.Field != "ValidA" || !slices.Equal(order, []string{"base_a"}) {
			t.Fatalf("invalid embedded base: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.ValidA = true
		cfg.Name = ""
		err = ValidateConfig(&cfg)
		d, ok = configerr.Details(err)
		if !ok || d.Component != "product" || d.Field != "Name" || !slices.Equal(order, []string{"base_a", "product"}) {
			t.Fatalf("invalid outer after valid base: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.Name = "ok"
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base_a", "product"}) {
			t.Fatalf("valid shadowed product: err=%v order=%v", err, order)
		}
	})

	t.Run("pointer_base_shadowed_by_pointer_outer", func(t *testing.T) {
		var order []string
		cfg := shadowedPtrProduct{
			ExportedBaseB: ExportedBaseB{ValidB: false, Order: &order},
			Name:          "ok",
			Order:         &order,
		}
		err := ValidateConfig(&cfg)
		d, ok := configerr.Details(err)
		if !ok || d.Component != "base_b" || d.Field != "ValidB" || !slices.Equal(order, []string{"base_b"}) {
			t.Fatalf("invalid pointer base: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.ValidB = true
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base_b", "ptr_product"}) {
			t.Fatalf("valid pointer shadowed product: err=%v order=%v", err, order)
		}
	})

	t.Run("two_embedded_bases_without_outer_validate", func(t *testing.T) {
		var order []string
		cfg := dualBaseNoOuter{
			ExportedBaseA: ExportedBaseA{ValidA: true, Order: &order},
			ExportedBaseB: ExportedBaseB{ValidB: false, Order: &order},
		}
		err := ValidateConfig(&cfg)
		d, ok := configerr.Details(err)
		if !ok || d.Component != "base_b" || d.Field != "ValidB" || !slices.Equal(order, []string{"base_a", "base_b"}) {
			t.Fatalf("second base invalid: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.ValidA = false
		cfg.ValidB = true
		err = ValidateConfig(&cfg)
		d, ok = configerr.Details(err)
		if !ok || d.Component != "base_a" || d.Field != "ValidA" || !slices.Equal(order, []string{"base_a"}) {
			t.Fatalf("first base invalid: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.ValidA = true
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base_a", "base_b"}) {
			t.Fatalf("both bases valid: err=%v order=%v", err, order)
		}
	})

	t.Run("two_embedded_bases_with_outer_validate", func(t *testing.T) {
		var order []string
		cfg := dualBaseWithOuter{
			ExportedBaseA: ExportedBaseA{ValidA: true, Order: &order},
			ExportedBaseB: ExportedBaseB{ValidB: false, Order: &order},
			Name:          "ok",
			Order:         &order,
		}
		err := ValidateConfig(&cfg)
		d, ok := configerr.Details(err)
		if !ok || d.Component != "base_b" || !slices.Equal(order, []string{"base_a", "base_b"}) {
			t.Fatalf("second base invalid with outer: err=%v detail=%+v order=%v", err, d, order)
		}

		order = nil
		cfg.ValidB = true
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base_a", "base_b", "dual_outer"}) {
			t.Fatalf("all three valid: err=%v order=%v", err, order)
		}
	})

	t.Run("promoted_chain_runs_base_once", func(t *testing.T) {
		var order []string
		promoted := outerPromotedOnly{ValidA: true, Order: &order}
		if err := ValidateConfig(&promoted); err != nil || !slices.Equal(order, []string{"base_a"}) {
			t.Fatalf("promoted chain ran base unexpected times: err=%v order=%v", err, order)
		}

		order = nil
		overMid := outerOverMid{
			MidPromoted: MidPromoted{ValidA: true, Order: &order},
			Name:        "ok",
			Order:       &order,
		}
		if err := ValidateConfig(&overMid); err != nil || !slices.Equal(order, []string{"base_a", "outer_over_mid"}) {
			t.Fatalf("outer over mid: err=%v order=%v", err, order)
		}
	})

	t.Run("embedded_pointer_struct", func(t *testing.T) {
		var order []string
		nilPtr := embeddedPtrConfig{Name: "ok", Order: &order}
		if err := ValidateConfig(&nilPtr); err != nil || !slices.Equal(order, []string{"embedded_ptr_outer"}) {
			t.Fatalf("nil embedded pointer: err=%v order=%v", err, order)
		}

		order = nil
		badPtr := embeddedPtrConfig{
			ExportedBaseA: &ExportedBaseA{ValidA: false, Order: &order},
			Name:          "ok",
			Order:         &order,
		}
		if err := ValidateConfig(&badPtr); !errors.Is(err, configerr.ErrInvalid) || !slices.Equal(order, []string{"base_a"}) {
			t.Fatalf("invalid embedded pointer: err=%v order=%v", err, order)
		}

		order = nil
		badPtr.ValidA = true
		if err := ValidateConfig(&badPtr); err != nil || !slices.Equal(order, []string{"base_a", "embedded_ptr_outer"}) {
			t.Fatalf("valid embedded pointer: err=%v order=%v", err, order)
		}
	})

	t.Run("generic_outer_struct", func(t *testing.T) {
		var order []string
		cfg := genericOuter[int]{
			ExportedBaseA: ExportedBaseA{ValidA: false, Order: &order},
			Extra:         1,
			Order:         &order,
		}
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrInvalid) || !slices.Equal(order, []string{"base_a"}) {
			t.Fatalf("invalid generic base: err=%v order=%v", err, order)
		}

		order = nil
		cfg.ValidA = true
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base_a", "generic_outer"}) {
			t.Fatalf("valid generic outer: err=%v order=%v", err, order)
		}
	})

	t.Run("unexported_embedded_promoted_without_panic", func(t *testing.T) {
		var order []string
		cfg := unexportedEmbeddedPromoted{Valid: false, Order: &order}
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrInvalid) || !slices.Equal(order, []string{"base"}) {
			t.Fatalf("unexported embedded promoted invalid: err=%v order=%v", err, order)
		}

		order = nil
		cfg.Valid = true
		if err := ValidateConfig(&cfg); err != nil || !slices.Equal(order, []string{"base"}) {
			t.Fatalf("unexported embedded promoted valid: err=%v order=%v", err, order)
		}
	})
}

type privateErrBase struct{}

func (privateErrBase) Validate() error {
	return errors.New("embedded-private-canary")
}

type outerWithPrivateEmbedded struct {
	privateErrBase
}

type outerWithNamedInvalid struct {
	Named ExportedBaseA
}

func (outerWithNamedInvalid) Validate() error { return nil }

func TestValidateConfigNamedFieldsAndRedaction(t *testing.T) {
	named := outerWithNamedInvalid{Named: ExportedBaseA{ValidA: false}}
	if err := ValidateConfig(&named); err != nil {
		t.Fatalf("named non-anonymous field should not be recursively validated: %v", err)
	}
	embeddedPrivate := outerWithPrivateEmbedded{}
	err := ValidateConfig(&embeddedPrivate)
	if !errors.Is(err, configerr.ErrInvalid) || strings.Contains(err.Error(), "embedded-private-canary") {
		t.Fatalf("embedded raw error not redacted/wrapped: %v", err)
	}
}

func TestLoadRejectsInvalidEmbeddedServerWhenOuterDefinesValidate(t *testing.T) {
	const validYAML = `ListenOn: 127.0.0.1:8443
TimeoutMillis: 2000
ShutdownWaitMillis: 5000
MaxConcurrent: 8
MaxBytes: 4096
Tenant: acme
`
	file := filepath.Join(t.TempDir(), "product.yaml")
	if err := os.WriteFile(file, []byte(validYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load[serverProductConfig](file)
	if err != nil || cfg.Tenant != "acme" || cfg.MaxConcurrent != 8 {
		t.Fatalf("valid YAML rejected: cfg=%+v err=%v", cfg, err)
	}

	invalidBaseYAML := strings.Replace(validYAML, "MaxConcurrent: 8", "MaxConcurrent: 0", 1)
	if err := os.WriteFile(file, []byte(invalidBaseYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = Load[serverProductConfig](file)
	d, ok := configerr.Details(err)
	if !errors.Is(err, configerr.ErrInvalid) || !ok || d.Component != "server" || d.Field != "MaxConcurrent" || cfg != (serverProductConfig{}) {
		t.Fatalf("invalid embedded Server accepted or leaked partial config: cfg=%+v err=%v detail=%+v", cfg, err, d)
	}
}

type unexportedPtrBase struct {
	Valid bool
}

func (u unexportedPtrBase) Validate() error {
	if !u.Valid {
		return configerr.New("uptr").Field("Valid", configerr.Invalid)
	}
	return nil
}

type outerNilUnexportedPtr struct {
	*unexportedPtrBase
}

type outerNilUnexportedIface struct {
	configValidator
}

type unexportedServerWrapper struct {
	Server `yaml:",inline"`
}

type outerShadowedUnexportedWrapper struct {
	unexportedServerWrapper `yaml:",inline"`
	Tenant                  string
}

func (c outerShadowedUnexportedWrapper) Validate() error {
	if c.Tenant == "" {
		return configerr.New("api").Field("Tenant", configerr.Required)
	}
	return nil
}

type outerShadowedUnexportedBase struct {
	unexportedPtrBase
	Tenant string
}

func (c outerShadowedUnexportedBase) Validate() error {
	if c.Tenant == "" {
		return configerr.New("api").Field("Tenant", configerr.Required)
	}
	return nil
}

type outerAmbiguousMixed struct {
	ExportedBaseA
	unexportedPtrBase
}

type unexportedMid struct {
	unexportedPtrBase
}

type outerDepthMasked struct {
	ExportedBaseA
	unexportedMid
}

type cyclicEmbeddedConfig struct {
	*cyclicEmbeddedConfig
	Valid bool
}

func (c *cyclicEmbeddedConfig) Validate() error {
	if !c.Valid {
		return configerr.New("cycle").Field("Valid", configerr.Invalid)
	}
	return nil
}

type nonValidatorValidate struct{}

func (nonValidatorValidate) Validate(int) error { return errors.New("not a zero-arg validator") }

type nonValidatorNoReturn struct{}

func (nonValidatorNoReturn) Validate() {}

type nonValidatorWrongReturn struct{}

func (nonValidatorWrongReturn) Validate() string { return "not an error" }

type outerWithUnexportedNonValidator struct {
	nonValidatorValidate
}

type outerWithUnexportedNoReturn struct {
	nonValidatorNoReturn
}

type outerWithUnexportedWrongReturn struct {
	nonValidatorWrongReturn
}

type outerNonValidatorOverUnexportedBase struct {
	unexportedPtrBase
}

func (outerNonValidatorOverUnexportedBase) Validate(int) error { return nil }

func TestValidateConfigEdgeCases(t *testing.T) {
	t.Run("nil_unexported_embedded_pointer_does_not_panic", func(t *testing.T) {
		var cfg outerNilUnexportedPtr
		if err := ValidateConfig(&cfg); err != nil {
			t.Fatalf("nil unexported embedded pointer = %v, want nil", err)
		}
	})

	t.Run("nil_unexported_embedded_interface_does_not_panic", func(t *testing.T) {
		var cfg outerNilUnexportedIface
		if err := ValidateConfig(&cfg); err != nil {
			t.Fatalf("nil unexported embedded interface = %v, want nil", err)
		}
	})

	t.Run("unexported_embedded_wrapping_exported_server_fails_closed", func(t *testing.T) {
		cfg := outerShadowedUnexportedWrapper{Tenant: "acme"}
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("shadowed unexported wrapper = %v, want ErrAssembly", err)
		}
	})

	t.Run("shadowed_unexported_validator_fails_closed", func(t *testing.T) {
		cfg := outerShadowedUnexportedBase{Tenant: "acme"}
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("shadowed unexported base = %v, want ErrAssembly", err)
		}
	})

	t.Run("ambiguous_exported_and_unexported_validators_fail_closed", func(t *testing.T) {
		var cfg outerAmbiguousMixed
		cfg.ValidA = true
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("ambiguous exported+unexported = %v, want ErrAssembly", err)
		}
	})

	t.Run("depth_masked_unexported_validator_fails_closed", func(t *testing.T) {
		var cfg outerDepthMasked
		cfg.ValidA = true
		if err := ValidateConfig(&cfg); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("depth-masked unexported = %v, want ErrAssembly", err)
		}
	})

	t.Run("cyclic_embedded_pointer_terminates", func(t *testing.T) {
		cfg := &cyclicEmbeddedConfig{Valid: true}
		cfg.cyclicEmbeddedConfig = cfg
		if err := ValidateConfig(cfg); err != nil {
			t.Fatalf("valid cyclic config = %v, want nil", err)
		}
		cfg.Valid = false
		if err := ValidateConfig(cfg); !errors.Is(err, configerr.ErrInvalid) {
			t.Fatalf("invalid cyclic config = %v, want ErrInvalid", err)
		}
	})

	t.Run("non_validator_validate_signature_ignored", func(t *testing.T) {
		var cfg outerWithUnexportedNonValidator
		if err := ValidateConfig(&cfg); err != nil {
			t.Fatalf("embedded Validate(int) error rejected: %v", err)
		}
		var noRet outerWithUnexportedNoReturn
		if err := ValidateConfig(&noRet); err != nil {
			t.Fatalf("embedded Validate() rejected: %v", err)
		}
		var wrongRet outerWithUnexportedWrongReturn
		if err := ValidateConfig(&wrongRet); err != nil {
			t.Fatalf("embedded Validate() string rejected: %v", err)
		}
		var overBase outerNonValidatorOverUnexportedBase
		if err := ValidateConfig(&overBase); !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("outer Validate(int) shadows promoted Validate(): got %v, want ErrAssembly", err)
		}
	})
}

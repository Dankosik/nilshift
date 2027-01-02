package main

import (
	"strings"
	"testing"
)

func TestCheckYAML(t *testing.T) {
	if err := checkYAML("ok.yaml", []byte("key: value\n")); err != nil {
		t.Fatalf("valid YAML rejected: %v", err)
	}
	for _, tc := range []struct {
		name string
		src  string
		want string
	}{
		{"empty.yaml", "", "invalid YAML"},
		{"null.yaml", "null\n", "empty YAML document"},
		{"dup.yaml", "a: 1\na: 2\n", "invalid YAML"},
		{"tab.yaml", "a: \"x\ty\"\n", "contains tab character"},
		{"multi.yaml", "a: 1\n---\nb: 2\n", "invalid YAML"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkYAML(tc.name, []byte(tc.src))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkYAML(%q) = %v, want substring %q", tc.name, err, tc.want)
			}
		})
	}
}

func TestCheckJSON(t *testing.T) {
	if err := checkJSON("ok.json", []byte("{\"a\":1}\n")); err != nil {
		t.Fatalf("valid JSON rejected: %v", err)
	}
	validRenovate := `{"$schema":"https://docs.renovatebot.com/renovate-schema.json","extends":["config:recommended"]}` + "\n"
	if err := checkJSON(".github/renovate.json", []byte(validRenovate)); err != nil {
		t.Fatalf("valid renovate config rejected: %v", err)
	}
	for _, tc := range []struct {
		name string
		path string
		src  string
		want string
	}{
		{"dup", "dup.json", "{\"a\":1,\"a\":2}\n", "invalid JSON"},
		{"trailing", "trailing.json", "{\"a\":1}{\"b\":2}\n", "trailing data"},
		{"renovate_empty", ".github/renovate.json", "{}\n", "must define $schema and extends"},
		{"renovate_missing_extends", ".github/renovate.json", `{"$schema":"https://docs.renovatebot.com/renovate-schema.json"}` + "\n", "must define $schema and extends"},
		{"renovate_missing_schema", ".github/renovate.json", `{"extends":["config:recommended"]}` + "\n", "must define $schema and extends"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkJSON(tc.path, []byte(tc.src))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("checkJSON(%q) = %v, want substring %q", tc.path, err, tc.want)
			}
		})
	}
}

//go:build integration

package adoption_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"go.yaml.in/yaml/v3"
)

func unmarshalStrictYAML(t *testing.T, data []byte, target any) {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	check(t, dec.Decode(target))
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected trailing YAML document: %v", err)
	}
}

type servicePostgresYAML struct {
	Address      string `yaml:"Address"`
	Database     string `yaml:"Database"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile,omitempty"`
	MaxConns     int32  `yaml:"MaxConns"`
}

type notesCacheYAML struct {
	Address      string `yaml:"Address"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile,omitempty"`
	MaxConns     int    `yaml:"MaxConns"`
}

type notesYAMLConfig struct {
	Profile       string               `yaml:"Profile"`
	ListenOn      string               `yaml:"ListenOn"`
	TimeoutMillis int64                `yaml:"TimeoutMillis"`
	MaxConcurrent int                  `yaml:"MaxConcurrent"`
	MaxBytes      int64                `yaml:"MaxBytes"`
	Postgres      *servicePostgresYAML `yaml:"Postgres,omitempty"`
	Cache         *notesCacheYAML      `yaml:"Cache,omitempty"`
}

func readNotesConfig(t *testing.T, path string) notesYAMLConfig {
	t.Helper()
	var cfg notesYAMLConfig
	unmarshalStrictYAML(t, read(t, path), &cfg)
	return cfg
}

func writeNotesConfig(t *testing.T, path string, cfg notesYAMLConfig) {
	t.Helper()
	data, err := yaml.Marshal(cfg)
	check(t, err)
	write(t, path, data)
}

func rewriteProduct(t *testing.T, dir string, moves ...pathRewrite) {
	t.Helper()
	rewriteProductModule(t, dir, "example.org/acme", moves...)
}

func (l *lab) prepare(t *testing.T) {
	t.Helper()
	for _, path := range []string{"go.mod", "go.sum", "deploy/postgres.sql", "deploy/valkey.conf"} {
		write(t, l.checkout+"/"+path, read(t, l.root+"/"+path))
	}
	for _, dir := range []string{"internal/platform", "examples/notes"} {
		check(t, os.CopyFS(l.checkout+"/"+dir, os.DirFS(l.root+"/"+dir)))
	}
	const notes = "/examples/notes"
	run(t, l.checkout, "git", "init", "-q", "-b", "main")
	l.commit(t)
	l.app = l.scratch + "/notes"
	l.compile(t, l.checkout, l.app, "build", "-tags=integration", "./examples/notes/integration")
	l.compile(t, l.checkout, l.scratch+"/migrate", "build", "./examples/notes/cmd/migrate")
	check(t, os.CopyFS(l.checkout+notes+"/integration/legacy", os.DirFS(l.checkout+notes+"/integration/testdata/notes")))
	cacheHooks := l.checkout + "/internal/platform/valkeyview/export_test.go"
	probeHooks := l.checkout + "/internal/platform/valkeyview/probe.go"
	check(t, os.Rename(cacheHooks, probeHooks))
	l.compile(t, l.checkout, l.scratch+"/repository", "test", "-c", "-tags=integration", "./examples/notes/integration/legacy")
	check(t, os.Rename(probeHooks, cacheHooks))
	l.prepareCase(t)
}

func (l *lab) seedMembers(t *testing.T) {
	t.Helper()
	l.assertDB(t, "SELECT NOT EXISTS (SELECT FROM app.space_member)")
	l.psql(t, "notes", `INSERT INTO app.space_member(issuer,subject,space_id,actor,can_read,can_edit) VALUES
    ('https://notes.test','alice',1,7,true,true),
    ('https://notes.test','bob',1,8,true,true),
    ('https://notes.test','reader',1,9,true,false),
    ('https://other.test','alice',2,7,true,true);`)
}

func (l *lab) configure(t *testing.T, c composition) {
	t.Helper()
	l.secrets(t, "notes", c)
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	l.configPath = l.checkout + "/examples/notes/integration/notes.yaml"
	if c.Postgres && c.Cache {
		return
	}
	cfg := readNotesConfig(t, l.configPath)
	if !c.Postgres {
		cfg.Postgres = nil
	}
	if !c.Cache {
		cfg.Cache = nil
	}
	l.configPath = l.scratch + "/notes.yaml"
	writeNotesConfig(t, l.configPath, cfg)
}

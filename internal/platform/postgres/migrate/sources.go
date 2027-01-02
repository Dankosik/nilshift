package migrate

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var fileName = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)

// Input pairs an fs.FS of versioned SQL migrations (00001_name.sql at the root
// or inside a single migrations/ directory) with an optional boolean VerifySQL
// postcondition query.
type Input struct {
	// FS contains non-empty SQL files named NNNNN_name.sql with unique positive versions.
	FS fs.FS
	// VerifySQL is an optional read-only SQL query that must return a single row with boolean true.
	VerifySQL string
}

type source struct {
	version int64
	name    string
	sha256  string
	data    []byte
}

func (o Options) collectSources() ([]source, error) {
	all, err := readSourcesFS(o.Base.FS)
	if err != nil {
		return nil, fmt.Errorf("migration input Base: %w", err)
	}
	for i, extra := range o.Extra {
		more, err := readSourcesFS(extra.FS)
		if err != nil {
			return nil, fmt.Errorf("migration input Extra[%d]: %w", i, err)
		}
		all = append(all, more...)
	}
	slices.SortFunc(all, func(a, b source) int { return cmp.Compare(a.version, b.version) })
	for i := 1; i < len(all); i++ {
		if all[i-1].version == all[i].version {
			return nil, fmt.Errorf("duplicate version %05d across inputs (%s and %s): %w", all[i].version, all[i-1].name, all[i].name, ErrSources)
		}
	}
	if o.River.Apply != nil && !slices.ContainsFunc(all, func(s source) bool {
		return strings.HasSuffix(s.name, "_river.sql")
	}) {
		return nil, fmt.Errorf("missing *_river.sql migration for River: %w", ErrSources)
	}
	return all, nil
}

func readSourcesFS(fsys fs.FS) ([]source, error) {
	if fsys == nil {
		return nil, fmt.Errorf("missing migration filesystem: %w", ErrSources)
	}
	dir := "."
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("open migration directory: %w", ErrSources)
	}
	if len(entries) == 1 && entries[0].IsDir() && entries[0].Name() == "migrations" {
		dir = "migrations"
		entries, err = fs.ReadDir(fsys, dir)
		if err != nil {
			return nil, fmt.Errorf("read migration directory: %w", ErrSources)
		}
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("no migration files: %w", ErrSources)
	}
	sources := make([]source, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		match := fileName.FindStringSubmatch(name)
		if entry.IsDir() || match == nil {
			return nil, fmt.Errorf("invalid migration entry, expected a file named 00001_example.sql: %w", ErrSources)
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version == 0 {
			return nil, fmt.Errorf("invalid version %s: %w", match[1], ErrSources)
		}
		if len(sources) > 0 && sources[len(sources)-1].version == version {
			return nil, fmt.Errorf("duplicate version %s: %w", match[1], ErrSources)
		}
		data, err := fs.ReadFile(fsys, path.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("read migration file %s: %w", name, ErrSources)
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("empty migration file %s: %w", name, ErrSources)
		}
		sources = append(sources, source{
			version: version,
			name:    name,
			sha256:  fmt.Sprintf("sha256:%x", sha256.Sum256(data)),
			data:    data,
		})
	}
	return sources, nil
}

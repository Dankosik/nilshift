//go:build integration

package main_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func (s *site) editor(t *testing.T, connections int32) (notes.Notes, notes.Identity) {
	t.Helper()
	cfg := s.config.Postgres
	cfg.MaxConns = connections
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "notes", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	s.exec(t, "INSERT INTO app.note(space_id,id,title,revision) VALUES (1,42,'first',7)")
	return notes.Notes{DB: pool}, notes.Identity{Issuer: s.issuer.Issuer, Subject: "alice"}
}

func (s *site) directEdit(t *testing.T) {
	editor, who := s.editor(t, 1)
	ctx := t.Context()
	key := uuid.New()
	edit := notes.Edit{ID: 42, Expected: 7, Title: "second"}
	before := editor.DB.Stat().AcquireCount()
	saved, err := editor.Rename(ctx, who, key, edit)
	check(t, err)
	replay, err := editor.Rename(ctx, who, key, edit)
	check(t, err)
	if saved != (notes.EditResult{Revision: 8, Changed: true}) || replay != (notes.EditResult{Revision: 8}) ||
		editor.DB.Stat().AcquireCount()-before != 2 {
		t.Fatalf("first edit %+v, replay %+v, acquisitions %d", saved, replay, editor.DB.Stat().AcquireCount()-before)
	}
	s.exec(t, "UPDATE app.space_member SET can_read=false WHERE space_id=1 AND actor=7")
	if got, err := editor.Get(ctx, who, edit.ID); got != (notes.Note{}) || !errors.Is(err, notes.ErrPermission) {
		t.Fatalf("read after revocation = (%v, %v), want no note and access denied", got, err)
	}
	var intact bool
	check(t, s.admin.QueryRow(ctx, `SELECT title='second' AND revision=8 AND
		(SELECT count(*)=1 AND bool_and(op=$1 AND expected=7) FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=42`, key).Scan(&intact))
	if !intact {
		t.Fatal("lost the confirmed edit after a failed read")
	}
}

func (s *site) concurrentEdits(t *testing.T, sameKey bool) {
	editor, who := s.editor(t, 2)
	type attempt struct {
		key  uuid.UUID
		edit notes.Edit
	}
	first := attempt{uuid.New(), notes.Edit{ID: 42, Expected: 7, Title: "second"}}
	edits := [2]attempt{first, first}
	if !sameKey {
		edits[1].key = uuid.New()
		edits[1].edit.Title = "alternative"
	}
	var results [2]notes.EditResult
	var errs [2]error
	ctx := t.Context()
	check(t, postgrestest.PrepareWriters(ctx, editor.DB, len(edits)))
	check(t, postgrestest.ConcurrentWrites(ctx, s.admin, pgx.Identifier{"app", "edit"}, len(edits),
		func(ctx context.Context, i int) error {
			results[i], errs[i] = editor.Rename(ctx, who, edits[i].key, edits[i].edit)
			return nil
		}))
	winner, loser := 0, 1
	if results[1].Changed {
		winner, loser = 1, 0
	}
	check(t, errs[winner])
	if results[winner] != (notes.EditResult{Revision: 8, Changed: true}) {
		t.Fatalf("winning edit = %+v", results[winner])
	}
	if sameKey {
		check(t, errs[loser])
		if results[loser] != (notes.EditResult{Revision: 8}) {
			t.Fatalf("same key = %+v, want the original revision without a change", results[loser])
		}
	} else if !errors.Is(errs[loser], notes.ErrVersionConflict) || results[loser] != (notes.EditResult{}) {
		t.Fatalf("other key = (%+v, %v), want only a revision conflict", results[loser], errs[loser])
	}
	var intact bool
	check(t, s.admin.QueryRow(ctx, `SELECT title=$1 AND revision=8 AND
		(SELECT count(*)=1 AND bool_and(title=$1 AND op=$2 AND expected=7) FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=42`, edits[winner].edit.Title, edits[winner].key).Scan(&intact))
	if !intact {
		t.Fatal("expected only the winning edit and its original intent")
	}
}

func (s *site) priorReceipt(t *testing.T) {
	prior, err := os.ReadFile("testdata/prior.sql")
	check(t, err)
	s.exec(t, string(prior))
	p := s.serve(t)
	t.Cleanup(func() { check(t, p.Stop()) })
	rename := call{
		method: "POST", path: "/v2/notes/80/rename", key: `"00000050-4c17-41d9-bc14-c391a1c99901"`,
		body: `{"expected":"7","title":"prior"}`, token: s.issuer.Access(t, "alice", "session", "notes-api"),
	}
	s.expect(t, p, rename, 200, `{"savedRevision":"8","href":"/v2/notes/80","replayed":true}`)
	rename.token = s.issuer.Access(t, "bob", "session", "notes-api")
	s.expect(t, p, rename, 409, "version_conflict")
	var intact bool
	check(t, s.admin.QueryRow(t.Context(), `SELECT title='prior' AND revision=8 AND subtitle='legacy'
		AND (SELECT count(*)=1 AND bool_and(actor=7 AND expected=7) FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=80`).Scan(&intact))
	if !intact {
		t.Fatal("prior decision changed during recovery")
	}
}

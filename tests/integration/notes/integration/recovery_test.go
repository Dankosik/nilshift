//go:build integration

package main_test

import (
	"os"
	"testing"
)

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

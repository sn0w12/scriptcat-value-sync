package store

import (
	"path/filepath"
	"testing"
)

func TestPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "value-sync.db")
	db, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	results, err := db.Push(t.Context(), "team", []PushChange{{Key: "a", Value: `"one"`}, {Key: "b", Value: `2`}})
	if err != nil {
		t.Fatalf("Push: %v", err)
	}
	if len(results) != 2 || results[1].Rev != 2 {
		t.Fatalf("results = %#v", results)
	}
	serverID := db.ServerID()
	if serverID == "" {
		t.Fatal("store has no server identity")
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err = Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	if db.ServerID() != serverID {
		t.Fatalf("server identity changed across reopen: %q != %q", db.ServerID(), serverID)
	}
	other, err := Open(filepath.Join(t.TempDir(), "other.db"))
	if err != nil {
		t.Fatalf("Open other: %v", err)
	}
	defer other.Close()
	if other.ServerID() == serverID {
		t.Fatal("separate databases must have different server identities")
	}
	pull, err := db.Pull(t.Context(), "team", 0, 100)
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(pull.Changes) != 2 || pull.Changes[0].Key != "a" || pull.Changes[0].Value != `"one"` || pull.Latest != 2 {
		t.Fatalf("pull after reopen = %#v", pull)
	}
	results, err = db.Push(t.Context(), "team", []PushChange{{Key: "a", Deleted: true}})
	if err != nil {
		t.Fatalf("Push after reopen: %v", err)
	}
	if results[0].Rev != 3 {
		t.Fatalf("rev after reopen = %d, want 3", results[0].Rev)
	}
	pull, err = db.Pull(t.Context(), "team", 2, 100)
	if err != nil {
		t.Fatalf("Pull incremental: %v", err)
	}
	if len(pull.Changes) != 1 || pull.Changes[0].Key != "a" || !pull.Changes[0].Deleted || pull.Changes[0].Value != "" {
		t.Fatalf("incremental pull = %#v", pull)
	}
}

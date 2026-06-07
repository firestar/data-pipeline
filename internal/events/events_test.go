package events

import "testing"

func TestRoundTrip(t *testing.T) {
	ev := &FSEvent{
		EventID: "evt-1",
		Origin:  "node-a",
		Seq:     7,
		Op:      OpCreate,
		Path:    "photos/x.jpg",
		Hash:    "deadbeef",
		Size:    1234,
		Mode:    0o644,
	}
	b, err := ev.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got, err := Unmarshal(b)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Path != ev.Path || got.Hash != ev.Hash || got.Seq != ev.Seq {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
}

func TestValidateMissingHashRejected(t *testing.T) {
	ev := &FSEvent{
		Schema:  SchemaVersion,
		EventID: "e",
		Origin:  "o",
		Op:      OpCreate,
		Path:    "p",
	}
	if err := ev.Validate(); err == nil {
		t.Fatal("expected validation error for create without hash")
	}
}

func TestValidateRenameRequiresOldPath(t *testing.T) {
	ev := &FSEvent{
		Schema:  SchemaVersion,
		EventID: "e",
		Origin:  "o",
		Op:      OpRename,
		Path:    "new",
	}
	if err := ev.Validate(); err == nil {
		t.Fatal("rename without old_path must fail validation")
	}
}

func TestManifestTombstone(t *testing.T) {
	m, err := UnmarshalManifest(nil)
	if err != nil {
		t.Fatalf("nil should be tombstone, got err: %v", err)
	}
	if m != nil {
		t.Fatal("nil bytes should return nil entry")
	}
}

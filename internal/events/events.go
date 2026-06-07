// Package events defines the on-the-wire shape of every change the agent
// publishes or consumes. The schema is the contract between origin and peers;
// keep it stable and add fields rather than rename them.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Op enumerates the kinds of filesystem change we replicate.
type Op string

const (
	OpCreate Op = "create"
	OpModify Op = "modify"
	OpDelete Op = "delete"
	OpRename Op = "rename"
)

// SchemaVersion is the on-the-wire schema version. Bumped when the layout
// changes in a backward-incompatible way.
const SchemaVersion = 1

// FSEvent is the wire format for a single filesystem change. Bytes for the
// content live in the blobstore under blob/{Hash}; this struct only carries
// metadata + the pointer.
type FSEvent struct {
	Schema  int    `json:"schema"`
	EventID string `json:"event_id"`
	Origin  string `json:"origin"`
	Seq     uint64 `json:"seq"`

	Op      Op     `json:"op"`
	Path    string `json:"path"`
	OldPath string `json:"old_path,omitempty"`

	Hash  string `json:"hash,omitempty"`
	Size  int64  `json:"size,omitempty"`
	Mode  uint32 `json:"mode,omitempty"`
	IsDir bool   `json:"is_dir,omitempty"`

	MtimeUnixNano int64 `json:"mtime_unix_nano,omitempty"`
	EmitUnixNano  int64 `json:"emit_unix_nano"`
}

// ManifestEntry is the value stored in the log-compacted manifest topic.
// Key = path. Tombstoned by publishing a nil value (handled at the bus layer).
type ManifestEntry struct {
	Schema int    `json:"schema"`
	Origin string `json:"origin"`
	Seq    uint64 `json:"seq"`
	Hash   string `json:"hash"`
	Size   int64  `json:"size"`
	Mode   uint32 `json:"mode"`
	IsDir  bool   `json:"is_dir,omitempty"`
}

// Marshal serialises an event to JSON bytes.
func (e *FSEvent) Marshal() ([]byte, error) {
	if e.Schema == 0 {
		e.Schema = SchemaVersion
	}
	return json.Marshal(e)
}

// Unmarshal parses an event from JSON bytes.
func Unmarshal(b []byte) (*FSEvent, error) {
	var e FSEvent
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, fmt.Errorf("event unmarshal: %w", err)
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return &e, nil
}

// Validate checks the required invariants for a wire event.
func (e *FSEvent) Validate() error {
	if e.Schema != SchemaVersion {
		return fmt.Errorf("event schema %d unsupported (want %d)", e.Schema, SchemaVersion)
	}
	if e.EventID == "" {
		return errors.New("event missing event_id")
	}
	if e.Origin == "" {
		return errors.New("event missing origin")
	}
	if e.Path == "" {
		return errors.New("event missing path")
	}
	switch e.Op {
	case OpCreate, OpModify:
		if e.Hash == "" && !e.IsDir {
			return errors.New("create/modify event missing hash")
		}
	case OpDelete:
		// hash optional
	case OpRename:
		if e.OldPath == "" {
			return errors.New("rename event missing old_path")
		}
	default:
		return fmt.Errorf("event has unknown op %q", e.Op)
	}
	return nil
}

// Marshal serialises a manifest entry.
func (m *ManifestEntry) Marshal() ([]byte, error) {
	if m.Schema == 0 {
		m.Schema = SchemaVersion
	}
	return json.Marshal(m)
}

// UnmarshalManifest parses a manifest entry.
func UnmarshalManifest(b []byte) (*ManifestEntry, error) {
	if len(b) == 0 {
		return nil, nil // tombstone
	}
	var m ManifestEntry
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("manifest unmarshal: %w", err)
	}
	return &m, nil
}

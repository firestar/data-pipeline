// Package config defines the YAML/env config for the fs-agent.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the top-level agent configuration.
type Config struct {
	// Origin is this server's unique identity. Required.
	Origin string `yaml:"origin"`

	// StateDir holds the local manifest and sequence files.
	StateDir string `yaml:"state_dir"`

	// Roots are the directories to watch. PoC supports one root; the rest
	// are documented as future work.
	Roots []string `yaml:"roots"`

	// Exclude is a list of substring patterns the watcher should ignore.
	Exclude []string `yaml:"exclude"`

	// Debounce is the per-path quiescence window before hashing.
	Debounce time.Duration `yaml:"debounce"`

	// MaxInFlight bounds concurrent uploads.
	MaxInFlight int `yaml:"max_in_flight"`

	// Bus selects and configures the bus backend.
	Bus BusConfig `yaml:"bus"`

	// Blob selects and configures the blobstore backend.
	Blob BlobConfig `yaml:"blob"`

	// Bootstrap controls the initial manifest catch-up.
	Bootstrap BootstrapConfig `yaml:"bootstrap"`
}

// BusConfig picks between in-memory and Kafka backends.
type BusConfig struct {
	Kind          string   `yaml:"kind"` // "kafka" | "memory"
	Brokers       []string `yaml:"brokers"`
	EventsTopic   string   `yaml:"events_topic"`
	ManifestTopic string   `yaml:"manifest_topic"`
	Group         string   `yaml:"group"`
}

// BlobConfig picks between in-memory and S3 backends.
type BlobConfig struct {
	Kind      string `yaml:"kind"` // "s3" | "memory"
	Endpoint  string `yaml:"endpoint"`
	Region    string `yaml:"region"`
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
	Bucket    string `yaml:"bucket"`
	UseSSL    bool   `yaml:"use_ssl"`
}

// BootstrapConfig controls the manifest catch-up pass.
type BootstrapConfig struct {
	Enabled bool `yaml:"enabled"`
	Workers int  `yaml:"workers"`
}

// Load reads YAML from path and applies env-var overrides for credentials.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var c Config
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	c.applyEnv()
	if err := c.normalize(); err != nil {
		return nil, err
	}
	return &c, nil
}

// LoadFromEnv constructs a config purely from environment variables. Used by
// the docker-compose deployment to skip mounting a YAML file.
func LoadFromEnv() (*Config, error) {
	c := &Config{
		Origin:      os.Getenv("FS_AGENT_ORIGIN"),
		StateDir:    envOr("FS_AGENT_STATE_DIR", "/var/lib/fs-agent"),
		Roots:       splitEnv("FS_AGENT_ROOTS"),
		Exclude:     splitEnv("FS_AGENT_EXCLUDE"),
		Debounce:    envDuration("FS_AGENT_DEBOUNCE", 300*time.Millisecond),
		MaxInFlight: envInt("FS_AGENT_MAX_INFLIGHT", 8),
		Bus: BusConfig{
			Kind:          envOr("FS_AGENT_BUS_KIND", "kafka"),
			Brokers:       splitEnv("FS_AGENT_BUS_BROKERS"),
			EventsTopic:   envOr("FS_AGENT_BUS_EVENTS_TOPIC", "fs.events.v1"),
			ManifestTopic: envOr("FS_AGENT_BUS_MANIFEST_TOPIC", "fs.manifest.v1"),
			Group:         envOr("FS_AGENT_BUS_GROUP", ""),
		},
		Blob: BlobConfig{
			Kind:      envOr("FS_AGENT_BLOB_KIND", "s3"),
			Endpoint:  os.Getenv("FS_AGENT_BLOB_ENDPOINT"),
			Region:    envOr("FS_AGENT_BLOB_REGION", "us-east-1"),
			AccessKey: os.Getenv("FS_AGENT_BLOB_ACCESS_KEY"),
			SecretKey: os.Getenv("FS_AGENT_BLOB_SECRET_KEY"),
			Bucket:    envOr("FS_AGENT_BLOB_BUCKET", "fs-blobs"),
			UseSSL:    envBool("FS_AGENT_BLOB_SSL", false),
		},
		Bootstrap: BootstrapConfig{
			Enabled: envBool("FS_AGENT_BOOTSTRAP", true),
			Workers: envInt("FS_AGENT_BOOTSTRAP_WORKERS", 8),
		},
	}
	if err := c.normalize(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) applyEnv() {
	if v := os.Getenv("FS_AGENT_BLOB_ACCESS_KEY"); v != "" {
		c.Blob.AccessKey = v
	}
	if v := os.Getenv("FS_AGENT_BLOB_SECRET_KEY"); v != "" {
		c.Blob.SecretKey = v
	}
	if v := os.Getenv("FS_AGENT_ORIGIN"); v != "" {
		c.Origin = v
	}
}

func (c *Config) normalize() error {
	if c.Origin == "" {
		return errors.New("config: origin is required")
	}
	if len(c.Roots) == 0 {
		return errors.New("config: at least one root is required")
	}
	if c.StateDir == "" {
		c.StateDir = filepath.Join(os.TempDir(), "fs-agent-"+c.Origin)
	}
	if c.Debounce <= 0 {
		c.Debounce = 300 * time.Millisecond
	}
	if c.MaxInFlight <= 0 {
		c.MaxInFlight = 8
	}
	if c.Bus.Kind == "" {
		c.Bus.Kind = "kafka"
	}
	if c.Bus.Group == "" {
		c.Bus.Group = "fs-agent-" + c.Origin
	}
	if c.Bus.EventsTopic == "" {
		c.Bus.EventsTopic = "fs.events.v1"
	}
	if c.Bus.ManifestTopic == "" {
		c.Bus.ManifestTopic = "fs.manifest.v1"
	}
	if c.Blob.Kind == "" {
		c.Blob.Kind = "s3"
	}
	if c.Bootstrap.Workers <= 0 {
		c.Bootstrap.Workers = 8
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	switch strings.ToLower(v) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return def
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	var out int
	if _, err := fmt.Sscanf(v, "%d", &out); err != nil {
		return def
	}
	return out
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func splitEnv(key string) []string {
	v := os.Getenv(key)
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := parts[:0]
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

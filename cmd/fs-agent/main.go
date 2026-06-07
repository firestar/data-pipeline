// Command fs-agent is the per-server sync agent: it watches one root,
// publishes changes to the bus, and applies remote changes locally.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/datapipes/fs-agent/internal/blobstore"
	"github.com/datapipes/fs-agent/internal/bus"
	"github.com/datapipes/fs-agent/internal/config"
	"github.com/datapipes/fs-agent/internal/manifest"
	"github.com/datapipes/fs-agent/internal/pipeline"
	"github.com/datapipes/fs-agent/internal/sequence"
	"github.com/datapipes/fs-agent/internal/watcher"
)

func main() {
	var (
		configPath string
		useEnv     bool
	)
	flag.StringVar(&configPath, "config", "", "Path to YAML config (skip to use env vars)")
	flag.BoolVar(&useEnv, "env", false, "Force env-only config")
	flag.Parse()

	if err := run(configPath, useEnv); err != nil {
		log.Fatalf("fs-agent: %v", err)
	}
}

func run(configPath string, useEnv bool) error {
	var (
		cfg *config.Config
		err error
	)
	if configPath != "" && !useEnv {
		cfg, err = config.Load(configPath)
	} else {
		cfg, err = config.LoadFromEnv()
	}
	if err != nil {
		return err
	}

	logger := log.New(os.Stderr, fmt.Sprintf("[%s] ", cfg.Origin), log.LstdFlags|log.Lmicroseconds)
	logger.Printf("starting fs-agent origin=%s root=%s bus=%s blob=%s",
		cfg.Origin, cfg.Roots[0], cfg.Bus.Kind, cfg.Blob.Kind)

	if err := os.MkdirAll(cfg.StateDir, 0o755); err != nil {
		return fmt.Errorf("state dir: %w", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Open per-state files.
	manifestPath := filepath.Join(cfg.StateDir, "manifest.json")
	seqPath := filepath.Join(cfg.StateDir, "sequence.json")
	man, err := manifest.Open(manifestPath)
	if err != nil {
		return err
	}
	seq, err := sequence.Open(seqPath)
	if err != nil {
		return err
	}

	// Build blobstore.
	blob, err := buildBlob(ctx, cfg)
	if err != nil {
		return err
	}
	defer blob.Close()

	// Build bus.
	b, err := buildBus(cfg)
	if err != nil {
		return err
	}
	defer b.Close()

	// Bootstrap: if enabled AND the local tree looks empty, pull current
	// state from the manifest topic before arming the watcher.
	if cfg.Bootstrap.Enabled {
		empty, err := dirIsEmpty(cfg.Roots[0])
		if err != nil {
			return err
		}
		if empty {
			logger.Printf("local root empty — bootstrapping from manifest")
			bootCfg := pipeline.BootstrapConfig{
				Origin:   cfg.Origin,
				Root:     cfg.Roots[0],
				Bus:      b,
				Blob:     blob,
				Manifest: man,
				Workers:  cfg.Bootstrap.Workers,
				Logger:   logger,
			}
			if err := pipeline.Bootstrap(ctx, bootCfg); err != nil {
				return fmt.Errorf("bootstrap: %w", err)
			}
		} else {
			logger.Printf("local root non-empty — skipping bootstrap")
		}
	}

	// Set up watcher → producer.
	w, err := watcher.NewFSNotify(watcher.Options{
		Debounce: cfg.Debounce,
		Ignore:   append(cfg.Exclude, ".fs-agent-", ".tmp"),
	})
	if err != nil {
		return err
	}
	defer w.Close()
	evCh, err := w.Watch(ctx, cfg.Roots[0])
	if err != nil {
		return err
	}

	prod, err := pipeline.NewProducer(pipeline.ProducerConfig{
		Origin:      cfg.Origin,
		Root:        cfg.Roots[0],
		Blob:        blob,
		Bus:         b,
		Manifest:    man,
		Seq:         seq,
		Debounce:    cfg.Debounce,
		MaxInFlight: cfg.MaxInFlight,
		Logger:      logger,
	})
	if err != nil {
		return err
	}

	// Consumer.
	cons, err := pipeline.NewConsumer(pipeline.ConsumerConfig{
		Origin:   cfg.Origin,
		Root:     cfg.Roots[0],
		Group:    cfg.Bus.Group,
		Bus:      b,
		Blob:     blob,
		Manifest: man,
		Logger:   logger,
	})
	if err != nil {
		return err
	}

	consDone := make(chan error, 1)
	go func() { consDone <- cons.Run(ctx) }()

	prodDone := make(chan struct{})
	go func() {
		prod.Run(ctx, evCh)
		close(prodDone)
	}()

	logger.Printf("ready — watching %s", cfg.Roots[0])

	select {
	case <-ctx.Done():
	case err := <-consDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			logger.Printf("consumer exited: %v", err)
		}
	case <-prodDone:
		logger.Printf("producer channel closed")
	}

	cancel()
	<-prodDone
	<-consDone
	logger.Printf("shut down cleanly")
	return nil
}

func buildBlob(ctx context.Context, cfg *config.Config) (blobstore.Store, error) {
	switch cfg.Blob.Kind {
	case "s3":
		return blobstore.NewS3(ctx, blobstore.S3Config{
			Endpoint:  cfg.Blob.Endpoint,
			Region:    cfg.Blob.Region,
			AccessKey: cfg.Blob.AccessKey,
			SecretKey: cfg.Blob.SecretKey,
			Bucket:    cfg.Blob.Bucket,
			UseSSL:    cfg.Blob.UseSSL,
		})
	case "memory":
		return blobstore.NewMemory(), nil
	default:
		return nil, fmt.Errorf("unknown blob kind %q", cfg.Blob.Kind)
	}
}

func buildBus(cfg *config.Config) (bus.Bus, error) {
	switch cfg.Bus.Kind {
	case "kafka":
		return bus.NewKafka(bus.KafkaConfig{
			Brokers:       cfg.Bus.Brokers,
			EventsTopic:   cfg.Bus.EventsTopic,
			ManifestTopic: cfg.Bus.ManifestTopic,
		})
	case "memory":
		return bus.NewMemory(), nil
	default:
		return nil, fmt.Errorf("unknown bus kind %q", cfg.Bus.Kind)
	}
}

func dirIsEmpty(path string) (bool, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		if os.IsNotExist(err) {
			return true, os.MkdirAll(path, 0o755)
		}
		return false, err
	}
	return len(entries) == 0, nil
}

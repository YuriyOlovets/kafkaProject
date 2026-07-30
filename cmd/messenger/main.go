package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/lovoo/goka"

	"awesomeProject/internal/messenger"
)

func main() {
	brokers := splitCSV(envOr("KAFKA_BROKERS", "kafka1:9092,kafka2:9092,kafka3:9092"))
	storagePath := envOr("GOKA_STORAGE", "/tmp/goka-storage")

	log.Printf("messenger start brokers=%v storage=%s", brokers, storagePath)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	tmc := messenger.TopicManagerConfig()
	tmBuilder := goka.TopicManagerBuilderWithConfig(goka.DefaultConfig(), tmc)

	runners := []struct {
		name  string
		graph *goka.GroupGraph
		path  string
	}{
		{"blocked-users", messenger.BlockProcessorGraph(), filepath.Join(storagePath, "blocked-users")},
		{"banned-words", messenger.BannedWordsProcessorGraph(), filepath.Join(storagePath, "banned-words")},
		{"message-filter", messenger.FilterProcessorGraph(), filepath.Join(storagePath, "message-filter")},
	}

	errCh := make(chan error, len(runners))

	for _, r := range runners {
		if err := os.MkdirAll(r.path, 0o755); err != nil {
			log.Fatalf("mkdir %s: %v", r.path, err)
		}

		proc, err := goka.NewProcessor(brokers, r.graph,
			goka.WithTopicManagerBuilder(tmBuilder),
			goka.WithStorageBuilder(messenger.StorageBuilder(r.path)),
		)
		if err != nil {
			log.Fatalf("processor %s: %v", r.name, err)
		}

		name := r.name
		go func(p *goka.Processor) {
			log.Printf("[%s] running", name)
			if err := p.Run(ctx); err != nil && ctx.Err() == nil {
				errCh <- err
				return
			}
			errCh <- nil
		}(proc)
	}

	select {
	case <-ctx.Done():
		log.Printf("shutdown signal")
	case err := <-errCh:
		if err != nil {
			log.Fatalf("processor failed: %v", err)
		}
	}

	// Дождаться остальных.
	for i := 0; i < len(runners)-1; i++ {
		<-errCh
	}
	log.Printf("messenger stopped")
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

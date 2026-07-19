package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"awesomeProject/internal/consumer"
	"awesomeProject/internal/message"
	"awesomeProject/internal/producer"
)

func main() {
	brokers := splitCSV(envOr("KAFKA_BROKERS", "kafka1:9092,kafka2:9092,kafka3:9092"))
	topic := envOr("KAFKA_TOPIC", "messages")
	instanceID := envOr("INSTANCE_ID", hostnameOr("app"))
	produceCount, _ := strconv.Atoi(envOr("PRODUCE_COUNT", "30"))
	produceIntervalMs, _ := strconv.Atoi(envOr("PRODUCE_INTERVAL_MS", "200"))

	log.Printf("старт приложения instance=%s brokers=%v topic=%s", instanceID, brokers, topic)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	prod := producer.New(brokers, topic)
	single := consumer.NewSingle(brokers, topic, instanceID)
	batch := consumer.NewBatch(brokers, topic, instanceID)

	defer func() {
		_ = prod.Close()
		_ = single.Close()
		_ = batch.Close()
	}()

	var wg sync.WaitGroup

	// Продюсер и оба консьюмера работают параллельно (как отдельные io-потоки).
	wg.Add(3)

	go func() {
		defer wg.Done()
		runProducer(ctx, prod, instanceID, produceCount, time.Duration(produceIntervalMs)*time.Millisecond)
	}()

	go func() {
		defer wg.Done()
		single.Run(ctx)
	}()

	go func() {
		defer wg.Done()
		batch.Run(ctx)
	}()

	wg.Wait()
	log.Printf("приложение instance=%s завершено", instanceID)
}

func runProducer(ctx context.Context, p *producer.Producer, instanceID string, count int, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for i := 1; i <= count; i++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			event := message.Event{
				ID:        fmt.Sprintf("%s-%d", instanceID, i),
				Payload:   fmt.Sprintf("hello from %s #%d", instanceID, i),
				CreatedAt: time.Now().UTC(),
			}
			if err := p.Send(ctx, event); err != nil {
				log.Printf("[producer] продолжаем работу после ошибки: %v", err)
			}
		}
	}
	log.Printf("[producer] отправлено %d сообщений, продюсер завершил отправку", count)
	// Консьюмеры продолжают работать до сигнала остановки.
	<-ctx.Done()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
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

func hostnameOr(fallback string) string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return fallback
	}
	return h
}

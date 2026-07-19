package producer

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"awesomeProject/internal/message"
)

// Producer отправляет сообщения в Kafka (модель push) с гарантией At Least Once.
type Producer struct {
	writer *kafka.Writer
	topic  string
}

// New создаёт продюсера.
//
// Параметры WriterConfig:
//   - RequiredAcks = RequireAll (acks=all): брокер ждёт подтверждения от всех in-sync реплик —
//     основа гарантии At Least Once (сообщение не считается отправленным, пока не записано надёжно).
//   - MaxAttempts: число повторных попыток при временных сбоях (аналог retries).
//   - Async = false: синхронное ожидание результата записи (удобнее для учебной проверки доставки).
//   - Balancer = LeastBytes: распределение сообщений по партициям.
func New(brokers []string, topic string) *Producer {
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll, // acks=all → At Least Once
		MaxAttempts:  5,                // retries
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	return &Producer{writer: w, topic: topic}
}

// Send сериализует Event и отправляет его в топик. Печатает отправляемое сообщение в консоль.
func (p *Producer) Send(ctx context.Context, event message.Event) error {
	data, err := message.Serialize(event)
	if err != nil {
		return err
	}

	fmt.Printf("[producer] отправка: %+v\n", event)

	err = p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.ID),
		Value: data,
		Time:  time.Now(),
	})
	if err != nil {
		log.Printf("[producer] ошибка отправки: %v", err)
		return err
	}
	return nil
}

// Close закрывает writer (io-поток к Kafka).
func (p *Producer) Close() error {
	return p.writer.Close()
}

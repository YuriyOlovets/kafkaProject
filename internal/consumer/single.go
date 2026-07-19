package consumer

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"awesomeProject/internal/message"
)

// SingleMessageConsumer читает по одному сообщению и коммитит оффсет автоматически.
type SingleMessageConsumer struct {
	reader *kafka.Reader
	name   string
}

// NewSingle создаёт консьюмера с уникальным group.id = single-message-group.
//
// Параметры ReaderConfig:
//   - GroupID: отдельная consumer group — читает те же сообщения, что и batch-консьюмер.
//   - CommitInterval > 0: автоматический commit оффсетов (аналог enable.auto.commit=true).
//   - MinBytes=1, MaxBytes небольшой: poll возвращает мало данных → обработка по одному сообщению.
//   - MaxWait: максимальное ожидание данных от брокера (fetch.max.wait.ms).
func NewSingle(brokers []string, topic, instanceID string) *SingleMessageConsumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "single-message-group",
		MinBytes:       1,                      // fetch.min.bytes — достаточно 1 байта
		MaxBytes:       10e3,                   // ограничиваем объём за один fetch
		MaxWait:        500 * time.Millisecond, // fetch.max.wait.ms
		CommitInterval: time.Second,            // авто-коммит оффсетов
		StartOffset:    kafka.FirstOffset,
	})
	return &SingleMessageConsumer{
		reader: r,
		name:   fmt.Sprintf("SingleMessageConsumer[%s]", instanceID),
	}
}

// Run читает сообщения в цикле до отмены контекста.
// Ошибки логируются, цикл продолжается.
func (c *SingleMessageConsumer) Run(ctx context.Context) {
	log.Printf("[%s] старт (auto-commit, по одному сообщению)", c.name)
	for {
		select {
		case <-ctx.Done():
			log.Printf("[%s] остановка", c.name)
			return
		default:
		}

		// ReadMessage блокируется до получения одного сообщения и учитывает auto-commit.
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[%s] ошибка poll/read: %v", c.name, err)
			continue
		}

		event, err := message.Deserialize(msg.Value)
		if err != nil {
			log.Printf("[%s] пропуск сообщения partition=%d offset=%d", c.name, msg.Partition, msg.Offset)
			continue
		}

		fmt.Printf("[%s] получено partition=%d offset=%d: %+v\n",
			c.name, msg.Partition, msg.Offset, event)

		// Имитация обработки одного сообщения.
		time.Sleep(50 * time.Millisecond)
	}
}

// Close закрывает reader (io-поток).
func (c *SingleMessageConsumer) Close() error {
	return c.reader.Close()
}

package consumer

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"awesomeProject/internal/message"
)

const batchSize = 10

// BatchMessageConsumer читает минимум batchSize сообщений за «poll»,
// обрабатывает пачку в цикле и один раз коммитит оффсет вручную.
type BatchMessageConsumer struct {
	reader *kafka.Reader
	name   string
}

// NewBatch создаёт консьюмера с уникальным group.id = batch-message-group.
//
// Параметры ReaderConfig:
//   - GroupID: другая consumer group — независимо получает те же сообщения, что single.
//   - CommitInterval = 0: авто-коммит выключен, коммит только через CommitMessages.
//   - MinBytes: fetch.min.bytes — брокер ждёт накопления данных перед ответом.
//   - MaxWait: fetch.max.wait.ms — если данных мало, ответ придёт по таймауту.
//   - MaxBytes: верхняя граница объёма данных за один fetch.
func NewBatch(brokers []string, topic, instanceID string) *BatchMessageConsumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "batch-message-group",
		MinBytes:       500,             // fetch.min.bytes — копим данные перед ответом
		MaxBytes:       10e6,            // fetch.max.bytes
		MaxWait:        2 * time.Second, // fetch.max.wait.ms
		CommitInterval: 0,               // ручной commit
		StartOffset:    kafka.FirstOffset,
	})
	return &BatchMessageConsumer{
		reader: r,
		name:   fmt.Sprintf("BatchMessageConsumer[%s]", instanceID),
	}
}

// Run накапливает минимум batchSize сообщений, обрабатывает пачку и вызывает Commit().
func (c *BatchMessageConsumer) Run(ctx context.Context) {
	log.Printf("[%s] старт (manual commit, batch >= %d)", c.name, batchSize)

	for {
		select {
		case <-ctx.Done():
			log.Printf("[%s] остановка", c.name)
			return
		default:
		}

		batch, err := c.pollBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[%s] ошибка poll: %v", c.name, err)
			continue
		}
		if len(batch) == 0 {
			continue
		}

		// Обработка пачки в цикле.
		for _, msg := range batch {
			event, err := message.Deserialize(msg.Value)
			if err != nil {
				log.Printf("[%s] пропуск partition=%d offset=%d", c.name, msg.Partition, msg.Offset)
				continue
			}
			fmt.Printf("[%s] получено partition=%d offset=%d: %+v\n",
				c.name, msg.Partition, msg.Offset, event)
			time.Sleep(20 * time.Millisecond)
		}

		// Один ручной commit после обработки всей пачки (At Least Once на стороне consumer).
		// Аналог consumer.Commit() / commitSync().
		if err := c.reader.CommitMessages(ctx, batch...); err != nil {
			log.Printf("[%s] ошибка commit: %v", c.name, err)
			continue
		}
		log.Printf("[%s] commit пачки из %d сообщений", c.name, len(batch))
	}
}

// pollBatch собирает минимум batchSize сообщений через FetchMessage (без авто-коммита).
// Ждём, пока накопится >= 10 сообщений (аналог poll с fetch.min.bytes / fetch.max.wait.ms).
// Если за общий таймаут сообщений нет — возвращаем пустую пачку.
func (c *BatchMessageConsumer) pollBatch(ctx context.Context) ([]kafka.Message, error) {
	batch := make([]kafka.Message, 0, batchSize)
	deadline := time.Now().Add(5 * time.Second)

	for len(batch) < batchSize {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if time.Now().After(deadline) {
			// Нет данных за отведённое время — пустой «poll».
			if len(batch) == 0 {
				return nil, nil
			}
			// Есть частичная пачка: продолжаем ждать до batchSize (требование «минимум 10»).
			deadline = time.Now().Add(5 * time.Second)
		}

		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msg, err := c.reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		batch = append(batch, msg)
	}

	return batch, nil
}

// Close закрывает reader.
func (c *BatchMessageConsumer) Close() error {
	return c.reader.Close()
}

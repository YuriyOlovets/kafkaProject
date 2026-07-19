package message

import (
	"encoding/json"
	"fmt"
	"time"
)

// Event — модель сообщения, которое отправляется в Kafka.
type Event struct {
	ID        string    `json:"id"`
	Payload   string    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

// Serialize сериализует Event в JSON. При ошибке пишет в консоль и возвращает error.
func Serialize(e Event) ([]byte, error) {
	data, err := json.Marshal(e)
	if err != nil {
		fmt.Printf("[serialize] ошибка сериализации: %v\n", err)
		return nil, err
	}
	return data, nil
}

// Deserialize десериализует JSON в Event. При ошибке пишет в консоль и возвращает error.
func Deserialize(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		fmt.Printf("[deserialize] ошибка десериализации: %v, raw=%q\n", err, string(data))
		return Event{}, err
	}
	return e, nil
}

package messenger

import (
	"encoding/json"
	"fmt"
)

// ChatMessage — входящее / отфильтрованное сообщение.
// Поля совместимы с заданием 2 (ksqlDB): user_id, recipient_id, message, timestamp.
type ChatMessage struct {
	UserID      string `json:"user_id"`
	RecipientID string `json:"recipient_id"`
	Message     string `json:"message"`
	Timestamp   string `json:"timestamp"`
	// Filtered — true, если текст прошёл цензуру (для логов/отладки).
	Filtered bool `json:"filtered,omitempty"`
}

// BlockEvent — событие блокировки/разблокировки.
// Ключ в Kafka: user_id (владелец списка блокировок).
type BlockEvent struct {
	UserID        string `json:"user_id"`
	BlockedUserID string `json:"blocked_user_id"`
	Action        string `json:"action"` // "block" | "unblock"
}

// BlockList — персистентный список заблокированных для одного пользователя (Goka group table).
type BlockList struct {
	Blocked []string `json:"blocked"`
}

// Contains проверяет, есть ли userID в списке блокировок.
func (b *BlockList) Contains(userID string) bool {
	if b == nil {
		return false
	}
	for _, id := range b.Blocked {
		if id == userID {
			return true
		}
	}
	return false
}

// Add добавляет пользователя в список (без дублей).
func (b *BlockList) Add(userID string) {
	if b.Contains(userID) {
		return
	}
	b.Blocked = append(b.Blocked, userID)
}

// Remove удаляет пользователя из списка.
func (b *BlockList) Remove(userID string) {
	if b == nil {
		return
	}
	out := b.Blocked[:0]
	for _, id := range b.Blocked {
		if id != userID {
			out = append(out, id)
		}
	}
	b.Blocked = out
}

// WordEvent — динамическое обновление списка запрещённых слов.
type WordEvent struct {
	Word   string `json:"word"`
	Action string `json:"action"` // "add" | "remove"
}

// WordSet — персистентный набор запрещённых слов (Goka group table).
type WordSet struct {
	Words []string `json:"words"`
}

func (w *WordSet) Contains(word string) bool {
	if w == nil {
		return false
	}
	for _, x := range w.Words {
		if equalFold(x, word) {
			return true
		}
	}
	return false
}

func (w *WordSet) Add(word string) {
	if w.Contains(word) {
		return
	}
	w.Words = append(w.Words, word)
}

func (w *WordSet) Remove(word string) {
	if w == nil {
		return
	}
	out := w.Words[:0]
	for _, x := range w.Words {
		if !equalFold(x, word) {
			out = append(out, x)
		}
	}
	w.Words = out
}

func equalFold(a, b string) bool {
	if len(a) != len(b) {
		// быстрый путь; для Unicode используем простой lower ниже
	}
	return len(a) == len(b) && (a == b || toLower(a) == toLower(b))
}

func toLower(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// --- JSON codecs для Goka ---

type ChatMessageCodec struct{}

func (c *ChatMessageCodec) Encode(value interface{}) ([]byte, error) {
	return json.Marshal(value)
}
func (c *ChatMessageCodec) Decode(data []byte) (interface{}, error) {
	var m ChatMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("ChatMessageCodec: %w", err)
	}
	return &m, nil
}

type BlockEventCodec struct{}

func (c *BlockEventCodec) Encode(value interface{}) ([]byte, error) {
	return json.Marshal(value)
}
func (c *BlockEventCodec) Decode(data []byte) (interface{}, error) {
	var e BlockEvent
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, fmt.Errorf("BlockEventCodec: %w", err)
	}
	return &e, nil
}

type BlockListCodec struct{}

func (c *BlockListCodec) Encode(value interface{}) ([]byte, error) {
	return json.Marshal(value)
}
func (c *BlockListCodec) Decode(data []byte) (interface{}, error) {
	var b BlockList
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("BlockListCodec: %w", err)
	}
	return &b, nil
}

type WordEventCodec struct{}

func (c *WordEventCodec) Encode(value interface{}) ([]byte, error) {
	return json.Marshal(value)
}
func (c *WordEventCodec) Decode(data []byte) (interface{}, error) {
	var e WordEvent
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, fmt.Errorf("WordEventCodec: %w", err)
	}
	return &e, nil
}

type WordSetCodec struct{}

func (c *WordSetCodec) Encode(value interface{}) ([]byte, error) {
	return json.Marshal(value)
}
func (c *WordSetCodec) Decode(data []byte) (interface{}, error) {
	var w WordSet
	if err := json.Unmarshal(data, &w); err != nil {
		return nil, fmt.Errorf("WordSetCodec: %w", err)
	}
	return &w, nil
}

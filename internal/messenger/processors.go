package messenger

import (
	"log"
	"strings"

	"github.com/lovoo/goka"
)

const (
	// Топики из задания.
	TopicMessages         goka.Stream = "messages"
	TopicFilteredMessages goka.Stream = "filtered_messages"
	TopicBlockedUsers     goka.Stream = "blocked_users"
	// Доп. топик для динамического обновления цензуры.
	TopicBannedWords goka.Stream = "banned_words"

	// Goka groups → group tables: <group>-table (персистентное хранилище).
	GroupBlockedUsers goka.Group = "blocked-users"
	GroupBannedWords  goka.Group = "banned-words"
	GroupFilter       goka.Group = "message-filter"

	// Ключ глобального набора запрещённых слов в group table.
	BannedWordsKey = "global"
)

// BlockedUsersTable — имя group table со списками блокировок.
func BlockedUsersTable() goka.Table {
	return goka.GroupTable(GroupBlockedUsers)
}

// BannedWordsTable — имя group table с запрещёнными словами.
func BannedWordsTable() goka.Table {
	return goka.GroupTable(GroupBannedWords)
}

// ProcessBlock обновляет персистентный список блокировок пользователя (group table).
// Ключ сообщения = user_id (кто блокирует).
func ProcessBlock(ctx goka.Context, msg interface{}) {
	event, ok := msg.(*BlockEvent)
	if !ok || event == nil {
		log.Printf("[blocked-users] неверный тип сообщения: %T", msg)
		return
	}
	if event.UserID == "" || event.BlockedUserID == "" {
		log.Printf("[blocked-users] пропуск: пустые поля: %+v", event)
		return
	}

	list, _ := ctx.Value().(*BlockList)
	if list == nil {
		list = &BlockList{}
	}

	switch strings.ToLower(event.Action) {
	case "block", "":
		list.Add(event.BlockedUserID)
		log.Printf("[blocked-users] %s заблокировал %s → %v", event.UserID, event.BlockedUserID, list.Blocked)
	case "unblock":
		list.Remove(event.BlockedUserID)
		log.Printf("[blocked-users] %s разблокировал %s → %v", event.UserID, event.BlockedUserID, list.Blocked)
	default:
		log.Printf("[blocked-users] неизвестный action=%q", event.Action)
		return
	}

	// Persist в group table (локально LevelDB + changelog в Kafka).
	ctx.SetValue(list)
}

// ProcessBannedWord обновляет персистентный набор запрещённых слов.
// Все события пишем под ключом BannedWordsKey (через Emit в процессоре-обёртке
// или ожидаем ключ "global" в топике). Здесь ключ берём из ctx.Key().
func ProcessBannedWord(ctx goka.Context, msg interface{}) {
	event, ok := msg.(*WordEvent)
	if !ok || event == nil {
		log.Printf("[banned-words] неверный тип: %T", msg)
		return
	}
	if event.Word == "" {
		log.Printf("[banned-words] пустое слово, пропуск")
		return
	}

	set, _ := ctx.Value().(*WordSet)
	if set == nil {
		set = &WordSet{}
	}

	switch strings.ToLower(event.Action) {
	case "add", "":
		set.Add(event.Word)
		log.Printf("[banned-words] добавлено %q → %v", event.Word, set.Words)
	case "remove":
		set.Remove(event.Word)
		log.Printf("[banned-words] удалено %q → %v", event.Word, set.Words)
	default:
		log.Printf("[banned-words] неизвестный action=%q", event.Action)
		return
	}

	ctx.SetValue(set)
}

// ProcessFilter — фильтрация потока messages:
// 1) Lookup списка блокировок получателя (group table blocked-users);
// 2) Lookup набора запрещённых слов;
// 3) маскирование → emit в filtered_messages.
// Рекомендуемый ключ сообщения — recipient_id (удобно для партиционирования).
func ProcessFilter(ctx goka.Context, msg interface{}) {
	m, ok := msg.(*ChatMessage)
	if !ok || m == nil {
		log.Printf("[filter] неверный тип: %T", msg)
		return
	}

	recipient := m.RecipientID
	if recipient == "" {
		recipient = ctx.Key()
	}

	// Lookup по recipient_id (надёжнее Join, если ключ Kafka временно расходится).
	if raw := ctx.Lookup(BlockedUsersTable(), recipient); raw != nil {
		if list, ok := raw.(*BlockList); ok && list.Contains(m.UserID) {
			log.Printf("[filter] DROP: %s → %s (отправитель в блок-листе)", m.UserID, m.RecipientID)
			return
		}
	}

	// Lookup глобального списка запрещённых слов.
	censored := m.Message
	if raw := ctx.Lookup(BannedWordsTable(), BannedWordsKey); raw != nil {
		if words, ok := raw.(*WordSet); ok {
			censored = Censor(m.Message, words.Words)
		}
	}

	out := &ChatMessage{
		UserID:      m.UserID,
		RecipientID: m.RecipientID,
		Message:     censored,
		Timestamp:   m.Timestamp,
		Filtered:    censored != m.Message,
	}

	log.Printf("[filter] PASS: %s → %s | %q → %q", out.UserID, out.RecipientID, m.Message, out.Message)
	ctx.Emit(TopicFilteredMessages, out.RecipientID, out)
}

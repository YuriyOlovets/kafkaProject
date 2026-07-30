package messenger

import (
	"github.com/lovoo/goka"
	"github.com/lovoo/goka/storage"
)

// TopicManagerConfig — RF=2 для changelog/stream топиков Goka.
func TopicManagerConfig() *goka.TopicManagerConfig {
	tmc := goka.NewTopicManagerConfig()
	tmc.Table.Replication = 2
	tmc.Stream.Replication = 2
	return tmc
}

// StorageBuilder — локальное персистентное хранилище (LevelDB) для group table.
func StorageBuilder(path string) storage.Builder {
	return storage.DefaultBuilder(path)
}

// BlockProcessorGraph — процессор списков блокировок (group table).
func BlockProcessorGraph() *goka.GroupGraph {
	return goka.DefineGroup(GroupBlockedUsers,
		goka.Input(TopicBlockedUsers, new(BlockEventCodec), ProcessBlock),
		goka.Persist(new(BlockListCodec)), // → blocked-users-table
	)
}

// BannedWordsProcessorGraph — процессор запрещённых слов (group table).
func BannedWordsProcessorGraph() *goka.GroupGraph {
	return goka.DefineGroup(GroupBannedWords,
		goka.Input(TopicBannedWords, new(WordEventCodec), ProcessBannedWord),
		goka.Persist(new(WordSetCodec)), // → banned-words-table
	)
}

// FilterProcessorGraph — фильтрация + цензура → filtered_messages.
func FilterProcessorGraph() *goka.GroupGraph {
	return goka.DefineGroup(GroupFilter,
		goka.Input(TopicMessages, new(ChatMessageCodec), ProcessFilter),
		// Lookup: произвольный ключ → список блокировок получателя / набор слов.
		goka.Lookup(BlockedUsersTable(), new(BlockListCodec)),
		goka.Lookup(BannedWordsTable(), new(WordSetCodec)),
		goka.Output(TopicFilteredMessages, new(ChatMessageCodec)),
	)
}

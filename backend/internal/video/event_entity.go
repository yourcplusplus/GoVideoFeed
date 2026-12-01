package video

import "time"

// ProcessedEvent 用于消费端幂等：同一 (consumer, event_id) 只处理一次。
// 与业务写入放在同一事务里，避免“先标记再失败”导致丢事件。
type ProcessedEvent struct {
	EventID   string    `gorm:"primaryKey;size:64"`
	Consumer  string    `gorm:"primaryKey;size:64"`
	CreatedAt time.Time `gorm:"autoCreateTime"`
}

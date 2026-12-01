package worker

import (
	"context"
	"encoding/json"
	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"time"

	oredis "github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

// StartOutboxPoller 以 at-least-once 方式投递 outbox：成功后标记 sent 保留记录，
// 失败按指数退避写回 retry_count/next_retry_at，不再直接删除。
func StartOutboxPoller(db *gorm.DB, tmq *rabbitmq.TimelineMQ) {
	if db == nil || tmq == nil {
		log.Printf("Outbox poller disabled: timeline mq is not initialized")
		return
	}

	go func() {
		for {
			var messages []video.OutboxMsg

			now := time.Now()
			err := db.Where("status = ?", "pending").
				Where("next_retry_at IS NULL OR next_retry_at <= ?", now).
				Order("create_time ASC").
				Limit(100).
				Find(&messages).Error

			if err != nil || len(messages) == 0 {
				time.Sleep(1 * time.Second)
				continue
			}

			for _, msg := range messages {
				err := tmq.PublishVideo(context.Background(), msg.VideoID, msg.CreateTime)
				if err == nil {
					if err := db.Model(&video.OutboxMsg{}).Where("id = ?", msg.ID).
						Updates(map[string]any{"status": "sent", "last_error": ""}).Error; err != nil {
						log.Printf("outbox 标记 sent 失败: id=%d, err=%v", msg.ID, err)
					}
					continue
				}

				retryCount := msg.RetryCount + 1
				backoff := time.Duration(1<<uint(min(retryCount, 6))) * time.Second
				next := time.Now().Add(backoff)
				if err := db.Model(&video.OutboxMsg{}).Where("id = ?", msg.ID).
					Updates(map[string]any{
						"retry_count":   retryCount,
						"next_retry_at": next,
						"last_error":    clip(err.Error(), 255),
					}).Error; err != nil {
					log.Printf("outbox 记录重试失败: id=%d, err=%v", msg.ID, err)
				}
				log.Printf("outbox 投递失败: id=%d video=%d retry=%d next=%s err=%v",
					msg.ID, msg.VideoID, retryCount, next.Format(time.RFC3339), err)
			}
		}
	}()
}

// StartConsumer 消费 timeline 事件写全局 ZSET。走统一重试/DLQ 语义，
// 不再 Redis 失败就无限 Nack(true)。
func StartConsumer(tmq *rabbitmq.TimelineMQ, queueName string, redisClient *rediscache.Client, rmq *rabbitmq.RabbitMQ) {
	if tmq == nil || rmq == nil || rmq.Conn == nil {
		log.Printf("Timeline consumer disabled: rabbitmq is not initialized")
		return
	}
	if redisClient == nil {
		log.Printf("Timeline consumer disabled: redis is not initialized")
		return
	}

	handler := func(ctx context.Context, body []byte) error {
		var event rabbitmq.TimelineEvent
		if err := json.Unmarshal(body, &event); err != nil {
			return Permanent(err)
		}
		if event.VideoID == 0 {
			return nil
		}
		timelineKey := redisClient.Key("feed:global_timeline")
		if err := redisClient.ZAdd(ctx, timelineKey, oredis.Z{
			Score:  float64(event.CreateTime),
			Member: fmt.Sprintf("%d", event.VideoID),
		}); err != nil {
			return err
		}
		_ = redisClient.ZRemRangeByRank(ctx, timelineKey, 0, -1001)
		return nil
	}

	go func() {
		for {
			ch, err := rmq.NewChannel()
			if err != nil {
				log.Printf("Timeline consumer: 创建 Channel 失败: %v, 5秒后重试", err)
				time.Sleep(5 * time.Second)
				continue
			}
			if err := ch.Qos(10, 0, false); err != nil {
				log.Printf("Timeline consumer: QoS 设置失败: %v", err)
			}

			log.Printf("Timeline consumer 已启动, queue=%s", queueName)
			err = RunConsumer(context.Background(), ch, queueName, handler)
			ch.Close()
			if err == nil {
				err = fmt.Errorf("consumer stopped")
			}
			log.Printf("Timeline consumer 退出: %v, 5秒后重连...", err)
			time.Sleep(5 * time.Second)
		}
	}()
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

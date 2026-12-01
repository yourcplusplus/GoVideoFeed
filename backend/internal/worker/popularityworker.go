package worker

import (
	"context"
	"encoding/json"
	"errors"

	"feedsystem_video_go/internal/middleware/rabbitmq"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/video"

	amqp "github.com/rabbitmq/amqp091-go"
)

type PopularityWorker struct {
	ch    *amqp.Channel
	cache *rediscache.Client
	queue string
}

func NewPopularityWorker(ch *amqp.Channel, cache *rediscache.Client, queue string) *PopularityWorker {
	return &PopularityWorker{ch: ch, cache: cache, queue: queue}
}

func (w *PopularityWorker) Run(ctx context.Context) error {
	if w == nil || w.ch == nil || w.cache == nil {
		return errors.New("popularity worker is not initialized")
	}
	if w.queue == "" {
		return errors.New("queue is required")
	}
	return RunConsumer(ctx, w.ch, w.queue, w.process)
}

func (w *PopularityWorker) process(ctx context.Context, body []byte) error {
	var evt rabbitmq.PopularityEvent
	if err := json.Unmarshal(body, &evt); err != nil {
		return Permanent(err)
	}
	if evt.VideoID == 0 || evt.Change == 0 {
		return nil
	}
	// 同一 event_id 重复投递只加一次分；Redis 故障返回 error 走重试。
	_, err := video.UpdatePopularityCacheOnce(ctx, w.cache, evt.EventID, evt.VideoID, evt.Change)
	return err
}

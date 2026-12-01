package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"feedsystem_video_go/internal/middleware/rabbitmq"
	"feedsystem_video_go/internal/video"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	likeBatchSize  = 50
	likeFlushEvery = 200 * time.Millisecond
)

type LikeWorker struct {
	ch     *amqp.Channel
	likes  *video.LikeRepository
	videos *video.VideoRepository
	queue  string
}

func NewLikeWorker(ch *amqp.Channel, likes *video.LikeRepository, videos *video.VideoRepository, queue string) *LikeWorker {
	return &LikeWorker{ch: ch, likes: likes, videos: videos, queue: queue}
}

func (w *LikeWorker) Run(ctx context.Context) error {
	if w == nil || w.ch == nil || w.likes == nil || w.videos == nil {
		return errors.New("like worker is not initialized")
	}
	if w.queue == "" {
		return errors.New("queue is required")
	}
	return RunBatchConsumer(ctx, w.ch, w.queue, likeBatchSize, likeFlushEvery, w.processBatch)
}

// processBatch 把连续的 like 事件合成一次事务；遇到 unlike 先 flush，
// 保证同一批内 like/unlike 的相对顺序不被并发打乱。
func (w *LikeWorker) processBatch(ctx context.Context, ds []amqp.Delivery) []error {
	results := make([]error, len(ds))
	pending := make([]*video.Like, 0, len(ds))
	pendingIdx := make([]int, 0, len(ds))

	flush := func() {
		if len(pending) == 0 {
			return
		}
		likes := pending
		indexes := pendingIdx
		pending = make([]*video.Like, 0, len(ds))
		pendingIdx = make([]int, 0, len(ds))

		seenVideo := make(map[uint]bool, len(likes))
		videoIDs := make([]uint, 0, len(likes))
		for _, like := range likes {
			if !seenVideo[like.VideoID] {
				seenVideo[like.VideoID] = true
				videoIDs = append(videoIDs, like.VideoID)
			}
		}
		exists, err := w.videos.ExistingIDs(ctx, videoIDs)
		if err != nil {
			for _, i := range indexes {
				results[i] = err
			}
			return
		}

		kept := make([]*video.Like, 0, len(likes))
		keptIdx := make([]int, 0, len(indexes))
		for j, like := range likes {
			if exists[like.VideoID] {
				kept = append(kept, like)
				keptIdx = append(keptIdx, indexes[j])
			}
		}
		if len(kept) == 0 {
			return
		}
		if _, err := w.likes.ApplyLikesBatch(ctx, kept); err != nil {
			for _, i := range keptIdx {
				results[i] = err
			}
		}
	}

	for i, d := range ds {
		var evt rabbitmq.LikeEvent
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			results[i] = Permanent(err)
			continue
		}
		if evt.UserID == 0 || evt.VideoID == 0 {
			continue
		}
		switch evt.Action {
		case "like":
			pending = append(pending, &video.Like{
				VideoID:   evt.VideoID,
				AccountID: evt.UserID,
				CreatedAt: time.Now(),
			})
			pendingIdx = append(pendingIdx, i)
		case "unlike":
			flush()
			if _, err := w.likes.ApplyUnlike(ctx, evt.VideoID, evt.UserID); err != nil {
				results[i] = err
			}
		default:
			// 未知 action：Ack
		}
	}
	flush()
	return results
}

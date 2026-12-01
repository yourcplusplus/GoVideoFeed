package video

import (
	"context"
	"strconv"
	"time"

	rediscache "feedsystem_video_go/internal/middleware/redis"
)

// 更新视频流行度缓存
func UpdatePopularityCache(ctx context.Context, cache *rediscache.Client, id uint, change int64) {
	if cache == nil || id == 0 || change == 0 {
		return
	}

	_ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))
	_ = cache.Del(context.Background(), cache.Key("video:entity:%d", id))

	now := time.Now().UTC().Truncate(time.Minute)
	windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
	member := strconv.FormatUint(uint64(id), 10)

	opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	_ = cache.ZincrBy(opCtx, windowKey, member, float64(change))
	_ = cache.Expire(opCtx, windowKey, 2*time.Hour)
}

// UpdatePopularityCacheOnce 按 eventID 做幂等：同一事件重复投递只加一次分。
// 返回 applied=false 表示重复事件；err 非空表示 Redis 故障，应走重试。
func UpdatePopularityCacheOnce(ctx context.Context, cache *rediscache.Client, eventID string, id uint, change int64) (applied bool, err error) {
	if cache == nil || id == 0 || change == 0 {
		return false, nil
	}
	if eventID == "" {
		UpdatePopularityCache(ctx, cache, id, change)
		return true, nil
	}

	_ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))
	_ = cache.Del(context.Background(), cache.Key("video:entity:%d", id))

	now := time.Now().UTC().Truncate(time.Minute)
	windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
	member := strconv.FormatUint(uint64(id), 10)

	opCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	return cache.IncrementHotOnce(
		opCtx,
		cache.Key("event:popularity:%s", eventID),
		windowKey,
		member,
		float64(change),
		time.Hour,
		2*time.Hour,
	)
}

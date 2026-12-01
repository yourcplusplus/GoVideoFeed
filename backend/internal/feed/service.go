package feed

import (
	"context"
	"encoding/json"
	rediscache "feedsystem_video_go/internal/middleware/redis"
	"feedsystem_video_go/internal/observability"
	"feedsystem_video_go/internal/video"
	"fmt"
	"log"
	"math/rand/v2"
	"sort"
	"strconv"
	"time"

	"github.com/patrickmn/go-cache"
	redis "github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const (
	// 关注流缓存必须随发布尽快失效。HANDOFF 原定 60s+±10s，但 2026-12-01 实测
	// S5 p95=69s（上限 70s），超过 p95≤60s 的验收线；因此基准降到 45s，
	// 抖动仍为 ±10s，TTL 落在 35–55s，p95 留出余量。
	defaultFollowingCacheTTL    = 45 * time.Second
	defaultFollowingCacheJitter = 10 * time.Second
)

type FeedService struct {
	repo                 *FeedRepository
	likeRepo             *video.LikeRepository
	rediscache           *rediscache.Client
	localcache           *cache.Cache
	followingCacheTTL    time.Duration
	followingCacheJitter time.Duration
	requestGroup         singleflight.Group
}

type CachedFeedData struct {
	PublicVideos []video.Video `json:"public_videos"`
}

func NewFeedService(repo *FeedRepository, likeRepo *video.LikeRepository, rediscache *rediscache.Client) *FeedService {
	return &FeedService{
		repo:                 repo,
		likeRepo:             likeRepo,
		rediscache:           rediscache,
		localcache:           cache.New(3*time.Second, 5*time.Second),
		followingCacheTTL:    defaultFollowingCacheTTL,
		followingCacheJitter: defaultFollowingCacheJitter,
	}
}

const entityNegativeValue = "null"

func (f *FeedService) GetVideoByIDs(ctx context.Context, videoIDs []uint) ([]*video.Video, error) {
	// L1 localcache -> L2 Redis -> L3 MySQL(批量 IN + singleflight + 30s 空值缓存)
	if len(videoIDs) == 0 {
		return []*video.Video{}, nil
	}

	videoMap := make(map[uint]*video.Video, len(videoIDs))
	var missedL1 []uint
	for _, id := range videoIDs {
		cacheKey := f.rediscache.Key("video:entity:%d", id)
		if f.localcache != nil {
			if v, found := f.localcache.Get(cacheKey); found {
				if data, ok := v.(video.Video); ok {
					videoMap[id] = &data
					observability.CacheRequests.WithLabelValues("l1", "hit").Inc()
					continue
				}
			}
		}
		observability.CacheRequests.WithLabelValues("l1", "miss").Inc()
		missedL1 = append(missedL1, id)
	}
	if len(missedL1) == 0 {
		return buildOrderedResult(videoIDs, videoMap), nil
	}

	var missedL2 []uint
	cacheKeys := make([]string, len(missedL1))
	for i, id := range missedL1 {
		cacheKeys[i] = f.rediscache.Key("video:entity:%d", id)
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	results, err := f.rediscache.MGet(cacheCtx, cacheKeys...)
	cancel()
	if err == nil {
		for i, res := range results {
			id := missedL1[i]
			str, ok := res.(string)
			if !ok || str == "" {
				observability.CacheRequests.WithLabelValues("l2", "miss").Inc()
				missedL2 = append(missedL2, id)
				continue
			}
			if str == entityNegativeValue {
				observability.CacheRequests.WithLabelValues("l2", "negative").Inc()
				continue
			}
			var v video.Video
			if err := json.Unmarshal([]byte(str), &v); err != nil {
				observability.CacheRequests.WithLabelValues("l2", "miss").Inc()
				missedL2 = append(missedL2, id)
				continue
			}
			videoMap[id] = &v
			if f.localcache != nil {
				f.localcache.Set(cacheKeys[i], v, 5*time.Second)
			}
			observability.CacheRequests.WithLabelValues("l2", "hit").Inc()
		}
	} else {
		missedL2 = missedL1
		observability.DBDegraded.WithLabelValues("redis_mget").Inc()
		log.Printf("L2 Redis MGet 失败，全部降级到 MySQL: %v", err)
	}
	if len(missedL2) == 0 {
		return buildOrderedResult(videoIDs, videoMap), nil
	}

	sort.Slice(missedL2, func(i, j int) bool { return missedL2[i] < missedL2[j] })
	sfKey := f.rediscache.Key("sf:entities:%v", missedL2)
	v, err, _ := f.requestGroup.Do(sfKey, func() (any, error) {
		dbCtx, dbCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer dbCancel()
		videos, err := f.repo.GetByIDs(dbCtx, missedL2)
		if err != nil {
			observability.VideoQueryErrors.Inc()
			return nil, err
		}
		found := make(map[uint]*video.Video, len(videos))
		for _, vid := range videos {
			found[vid.ID] = vid
		}
		for _, id := range missedL2 {
			cacheKey := f.rediscache.Key("video:entity:%d", id)
			if vid := found[id]; vid != nil {
				if b, err := json.Marshal(vid); err == nil {
					f.cacheEntityAsync(cacheKey, b, time.Hour)
				}
				if f.localcache != nil {
					f.localcache.Set(cacheKey, *vid, 5*time.Second)
				}
			} else {
				// 30s 空值缓存：已删除 ID 不再每次打 DB
				f.cacheEntityAsync(cacheKey, []byte(entityNegativeValue), 30*time.Second)
			}
		}
		return found, nil
	})
	if err != nil {
		return nil, err
	}
	found := v.(map[uint]*video.Video)
	for _, id := range missedL2 {
		if vid := found[id]; vid != nil {
			videoMap[id] = vid
		}
	}
	if shortfall := len(missedL2) - len(found); shortfall > 0 {
		observability.VideoShortfall.Add(float64(shortfall))
	}
	return buildOrderedResult(videoIDs, videoMap), nil
}

func (f *FeedService) cacheEntityAsync(key string, value []byte, ttl time.Duration) {
	go func() {
		setCtx, setCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer setCancel()
		_ = f.rediscache.SetBytes(setCtx, key, value, ttl)
	}()
}

// 查询最新视频 (冷热分离 + 游标分页)
func (f *FeedService) ListLatest(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListLatestResponse, error) {
	if f.rediscache == nil {
		return f.listLatestFromDB(ctx, limit, latestBefore, viewerAccountID)
	}

	// 获取 ZSET 中最老的一条数据
	zsetTail, err := f.rediscache.ZRangeWithScores(ctx, f.rediscache.Key("feed:global_timeline"), 0, 0)

	if err != nil {
		return f.listLatestFromDB(ctx, limit, latestBefore, viewerAccountID)
	}

	isZsetEmpty := len(zsetTail) == 0

	if isZsetEmpty {
		//全局静态锁：无视所有用户的不同时间戳游标
		sfKey := f.rediscache.Key("sf:fallback:global_timeline_rebuild")

		v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
			// 无视游标，直接去 MySQL 捞最新的 1000 条
			dbVideos, err := f.repo.ListLatest(ctx, 1000, time.Time{})
			if err != nil {
				return nil, err
			}
			if len(dbVideos) == 0 {
				return "EMPTY_DB", nil // 防无限递归
			}

			// 重建 ZSET
			bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var zElements []redis.Z
			for _, vid := range dbVideos {
				zElements = append(zElements, redis.Z{
					Score:  float64(vid.CreateTime.UnixMilli()),
					Member: fmt.Sprintf("%d", vid.ID),
				})
			}
			f.rediscache.ZAdd(bgCtx, f.rediscache.Key("feed:global_timeline"), zElements...)
			return "SUCCESS", nil
		})

		if err != nil {
			return ListLatestResponse{}, err
		}
		if v == "EMPTY_DB" {
			return ListLatestResponse{HasMore: false}, nil
		}

		// 让所有被阻塞的请求重新查一遍
		return f.ListLatest(ctx, limit, latestBefore, viewerAccountID)
	}

	watermark := int64(zsetTail[0].Score)
	reqTime := time.Now().UnixMilli()
	if !latestBefore.IsZero() {
		reqTime = latestBefore.UnixMilli()
	}

	var baseVideos []*video.Video

	if reqTime <= watermark {
		//冷数据降级查库

		// 针对个别用户的防并发（此时可以用时间戳做锁，因为冷尾流量极小）
		sfKey := f.rediscache.Key("sf:cold:listLatest:%d:%d", limit, reqTime)
		v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
			return f.repo.ListLatest(ctx, limit, latestBefore)
		})
		if err != nil {
			return ListLatestResponse{}, err
		}
		baseVideos = v.([]*video.Video)
		// 不回写 ZSET，防止冷数据污染热点时间线

	} else {
		// 热数据直接查redis
		maxScore := "+inf"
		if !latestBefore.IsZero() {
			maxScore = fmt.Sprintf("%d", reqTime-1) // 防重复
		}

		videoIDsStr, err := f.rediscache.ZRevRangeByScore(ctx, f.rediscache.Key("feed:global_timeline"), maxScore, "-inf", 0, int64(limit))
		if err != nil {
			return ListLatestResponse{}, err
		}

		var videoIDs []uint
		for _, idStr := range videoIDsStr {
			if id, err := strconv.ParseUint(idStr, 10, 64); err == nil {
				videoIDs = append(videoIDs, uint(id))
			}
		}

		if len(videoIDs) > 0 {
			baseVideos, err = f.GetVideoByIDs(ctx, videoIDs)
			if err != nil {
				return ListLatestResponse{}, err
			}
		}

		// 刚好击穿了冷热边界
		if len(baseVideos) < limit {
			remainLimit := limit - len(baseVideos) // 计算还差几个

			var coldCursor time.Time
			if len(baseVideos) > 0 {
				coldCursor = baseVideos[len(baseVideos)-1].CreateTime
			} else {
				coldCursor = latestBefore
			}

			sfKey := f.rediscache.Key("sf:stitch:listLatest:%d:%d", remainLimit, coldCursor.UnixMilli())
			v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
				return f.repo.ListLatest(ctx, remainLimit, coldCursor)
			})

			if err == nil {
				coldVideos := v.([]*video.Video)
				baseVideos = append(baseVideos, coldVideos...)
			}
		}
	}

	var nextTime int64
	if len(baseVideos) > 0 {
		// 将本页最后一条视频的时间作为下一次请求的游标
		nextTime = baseVideos[len(baseVideos)-1].CreateTime.UnixMilli()
	}
	hasMore := len(baseVideos) == limit

	feedVideos, err := f.buildFeedVideos(ctx, baseVideos, viewerAccountID)
	if err != nil {
		return ListLatestResponse{}, err
	}

	return ListLatestResponse{
		VideoList: feedVideos,
		NextTime:  nextTime,
		HasMore:   hasMore,
	}, nil
}

func (f *FeedService) listLatestFromDB(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListLatestResponse, error) {
	videos, err := f.repo.ListLatest(ctx, limit, latestBefore)
	if err != nil {
		return ListLatestResponse{}, err
	}
	feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLatestResponse{}, err
	}
	var nextTime int64
	if len(videos) > 0 {
		nextTime = videos[len(videos)-1].CreateTime.UnixMilli()
	}
	return ListLatestResponse{
		VideoList: feedVideos,
		NextTime:  nextTime,
		HasMore:   len(videos) == limit,
	}, nil
}

// 按照点赞数查询视频
func (f *FeedService) ListLikesCount(ctx context.Context, limit int, cursor *LikesCountCursor, viewerAccountID uint) (ListLikesCountResponse, error) {
	videos, err := f.repo.ListLikesCountWithCursor(ctx, limit, cursor)
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	hasMore := len(videos) == limit
	feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListLikesCountResponse{}, err
	}
	resp := ListLikesCountResponse{
		VideoList: feedVideos,
		HasMore:   hasMore,
	}
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextLikesCountBefore := last.LikesCount
		nextIDBefore := last.ID
		resp.NextLikesCountBefore = &nextLikesCountBefore
		resp.NextIDBefore = &nextIDBefore
	}
	return resp, nil
}

// 按照关注列表查询视频
func (f *FeedService) ListByFollowing(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListByFollowingResponse, error) {
	doListByFollowingFromDB := func() (ListByFollowingResponse, error) {
		videos, err := f.repo.ListByFollowing(ctx, limit, viewerAccountID, latestBefore)
		if err != nil {
			return ListByFollowingResponse{}, err
		}
		var nextTime int64
		if len(videos) > 0 {
			nextTime = videos[len(videos)-1].CreateTime.Unix()
		} else {
			nextTime = 0
		}
		hasMore := len(videos) == limit
		feedVideos, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
		if err != nil {
			return ListByFollowingResponse{}, err
		}
		resp := ListByFollowingResponse{
			VideoList: feedVideos,
			NextTime:  nextTime,
			HasMore:   hasMore,
		}
		return resp, nil
	}
	if viewerAccountID != 0 && f.rediscache != nil {
		before := int64(0)
		if !latestBefore.IsZero() {
			before = latestBefore.Unix()
		}
		cacheKey := f.rediscache.Key("feed:listByFollowing:limit=%d:accountID=%d:before=%d", limit, viewerAccountID, before)
		return f.fillFollowingFeedCache(ctx, cacheKey, doListByFollowingFromDB)
	}
	return doListByFollowingFromDB()
}

// fillFollowingFeedCache 读取关注流缓存，未命中时回源。
// 进程内用 singleflight 合并并发回源，跨实例仍用 Redis 锁做尽力去重；
// 缓存 TTL 带随机抖动，避免同一批 key 集中过期再次打穿 MySQL。
func (f *FeedService) fillFollowingFeedCache(ctx context.Context, cacheKey string, load func() (ListByFollowingResponse, error)) (ListByFollowingResponse, error) {
	if resp, ok := f.getFollowingFeedCache(ctx, cacheKey); ok {
		return resp, nil
	}

	sfKey := "sf:following:" + cacheKey
	v, err, _ := f.requestGroup.Do(sfKey, func() (any, error) {
		// 等待 singleflight 期间可能已被其他请求回填
		if resp, ok := f.getFollowingFeedCache(ctx, cacheKey); ok {
			return resp, nil
		}

		lockKey := "lock:" + cacheKey
		token, locked, lockErr := f.rediscache.Lock(ctx, lockKey, 2*time.Second)
		if lockErr == nil && locked {
			defer func() { _ = f.rediscache.Unlock(context.Background(), lockKey, token) }()
			if resp, ok := f.getFollowingFeedCache(ctx, cacheKey); ok {
				return resp, nil
			}
		}

		resp, err := load()
		if err != nil {
			return nil, err
		}
		f.setFollowingFeedCache(ctx, cacheKey, resp)
		return resp, nil
	})
	if err != nil {
		return ListByFollowingResponse{}, err
	}
	resp, _ := v.(ListByFollowingResponse)
	return resp, nil
}

func (f *FeedService) getFollowingFeedCache(ctx context.Context, cacheKey string) (ListByFollowingResponse, bool) {
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	b, err := f.rediscache.GetBytes(cacheCtx, cacheKey)
	if err != nil {
		return ListByFollowingResponse{}, false
	}
	var cached ListByFollowingResponse
	if err := json.Unmarshal(b, &cached); err != nil {
		return ListByFollowingResponse{}, false
	}
	return cached, true
}

func (f *FeedService) setFollowingFeedCache(ctx context.Context, cacheKey string, resp ListByFollowingResponse) {
	b, err := json.Marshal(resp)
	if err != nil {
		return
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_ = f.rediscache.SetBytes(cacheCtx, cacheKey, b, f.followingCacheTTLWithJitter())
}

// followingCacheTTLWithJitter 返回单条关注流缓存的 TTL：基准值 ± 抖动。
func (f *FeedService) followingCacheTTLWithJitter() time.Duration {
	ttl := f.followingCacheTTL
	if ttl <= 0 {
		ttl = defaultFollowingCacheTTL
	}
	jitter := f.followingCacheJitter
	if jitter <= 0 {
		return ttl
	}
	ttl += rand.N(2*jitter+1) - jitter
	if ttl < time.Second {
		return time.Second
	}
	return ttl
}

func (f *FeedService) ListByPopularity(ctx context.Context, limit int, reqAsOf int64, offset int, viewerAccountID uint, latestPopularity int64, latestBefore time.Time, latestIDBefore uint) (ListByPopularityResponse, error) {
	// Redis 热榜（稳定分页：as_of + offset）
	if f.rediscache != nil {
		asOf := time.Now().UTC().Truncate(time.Minute)
		if reqAsOf > 0 {
			asOf = time.Unix(reqAsOf, 0).UTC().Truncate(time.Minute)
		}

		const win = 60
		keys := make([]string, 0, win)
		for i := 0; i < win; i++ {
			keys = append(keys, f.rediscache.Key("hot:video:1m:%s", asOf.Add(-time.Duration(i)*time.Minute).Format("200601021504")))
		}

		dest := f.rediscache.Key("hot:video:merge:1m:%s", asOf.Format("200601021504")) // 快照key：同一个as_of页内复用
		opCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()

		// 同一分钟快照的合并只做一次，避免 60 个 ZSET 的 ZUnionStore 被并发重复执行。
		sfKey := f.rediscache.Key("sf:hot:merge:%d", asOf.Unix())
		_, _, _ = f.requestGroup.Do(sfKey, func() (any, error) {
			exists, _ := f.rediscache.Exists(opCtx, dest)
			if !exists {
				_ = f.rediscache.ZUnionStore(opCtx, dest, keys, "SUM")
				_ = f.rediscache.Expire(opCtx, dest, 2*time.Minute) // 给翻页留时间
			}
			return nil, nil
		})

		start := int64(offset)
		stop := start + int64(limit) - 1
		members, err := f.rediscache.ZRevRange(opCtx, dest, start, stop)
		if err == nil && len(members) == 0 {
			if offset > 0 {
				return ListByPopularityResponse{
					VideoList:  []FeedVideoItem{},
					AsOf:       asOf.Unix(),
					NextOffset: offset,
					HasMore:    false,
				}, nil
			}
		}
		if err == nil && len(members) > 0 {
			ids := make([]uint, 0, len(members))
			for _, m := range members {
				u, err := strconv.ParseUint(m, 10, 64)
				if err == nil && u > 0 {
					ids = append(ids, uint(u))
				}
			}

			videos, err := f.repo.GetByIDs(ctx, ids)
			if err == nil {
				byID := make(map[uint]*video.Video, len(videos))
				for _, v := range videos {
					byID[v.ID] = v
				}
				ordered := make([]*video.Video, 0, len(ids))
				for _, id := range ids {
					if v := byID[id]; v != nil {
						ordered = append(ordered, v)
					}
				}
				items, err := f.buildFeedVideos(ctx, ordered, viewerAccountID)
				if err != nil {
					return ListByPopularityResponse{}, err
				}
				resp := ListByPopularityResponse{
					VideoList:  items,
					AsOf:       asOf.Unix(),
					NextOffset: offset + len(items),
					HasMore:    len(items) == limit,
				}
				if len(ordered) > 0 {
					last := ordered[len(ordered)-1]
					nextPopularity := last.Popularity
					nextBefore := last.CreateTime
					nextID := last.ID
					resp.NextLatestPopularity = &nextPopularity
					resp.NextLatestBefore = &nextBefore
					resp.NextLatestIDBefore = &nextID
				}
				return resp, nil
			}
		}
	}

	videos, err := f.repo.ListByPopularity(ctx, limit, latestPopularity, latestBefore, latestIDBefore)
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	items, err := f.buildFeedVideos(ctx, videos, viewerAccountID)
	if err != nil {
		return ListByPopularityResponse{}, err
	}
	resp := ListByPopularityResponse{
		VideoList:  items,
		AsOf:       0,
		NextOffset: 0,
		HasMore:    len(items) == limit,
	}
	if len(videos) > 0 {
		last := videos[len(videos)-1]
		nextPopularity := last.Popularity
		nextBefore := last.CreateTime
		nextID := last.ID
		resp.NextLatestPopularity = &nextPopularity
		resp.NextLatestBefore = &nextBefore
		resp.NextLatestIDBefore = &nextID
	}
	return resp, nil
}

func (f *FeedService) buildFeedVideos(ctx context.Context, videos []*video.Video, viewerAccountID uint) ([]FeedVideoItem, error) {
	feedVideos := make([]FeedVideoItem, 0, len(videos))
	videoIDs := make([]uint, len(videos))
	for i, v := range videos {
		videoIDs[i] = v.ID
	}
	likedMap, err := f.likeRepo.BatchGetLiked(ctx, videoIDs, viewerAccountID)
	if err != nil {
		return nil, err
	}
	for _, video := range videos {
		feedVideos = append(feedVideos, FeedVideoItem{
			ID:          video.ID,
			Author:      FeedAuthor{ID: video.AuthorID, Username: video.Username},
			Title:       video.Title,
			Description: video.Description,
			PlayURL:     video.PlayURL,
			CoverURL:    video.CoverURL,
			CreateTime:  video.CreateTime.Unix(),
			LikesCount:  video.LikesCount,
			IsLiked:     likedMap[video.ID],
		})
	}
	return feedVideos, nil
}

func buildOrderedResult(orderedIDs []uint, dataMap map[uint]*video.Video) []*video.Video {
	res := make([]*video.Video, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		if v, exits := dataMap[id]; exits && v != nil {
			res = append(res, v)
		}
	}
	return res
}

func (f *FeedService) ListByTag(ctx context.Context, tagName string, limit int, viewerAccountID uint) ([]FeedVideoItem, error) {
	videos, err := f.repo.ListByTag(ctx, tagName, limit)
	if err != nil {
		return nil, err
	}
	return f.buildFeedVideos(ctx, videos, viewerAccountID)
}

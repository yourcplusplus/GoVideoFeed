package feed

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	rediscache "feedsystem_video_go/internal/middleware/redis"
)

func TestGetVideoByIDsNegativeCacheSkipsDB(t *testing.T) {
	mr := miniredis.RunT(t)
	client := rediscache.NewClient(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}), "")
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	if err := client.SetBytes(ctx, "video:entity:42", []byte(entityNegativeValue), time.Minute); err != nil {
		t.Fatalf("set negative cache: %v", err)
	}

	// repo is nil on purpose: a negative hit must not touch MySQL.
	f := &FeedService{rediscache: client}
	got, err := f.GetVideoByIDs(ctx, []uint{42})
	if err != nil {
		t.Fatalf("GetVideoByIDs: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("got %d videos, want 0", len(got))
	}
}

func newTestFeedService(t *testing.T, mr *miniredis.Miniredis, ttl, jitter time.Duration) *FeedService {
	t.Helper()
	client := rediscache.NewClient(goredis.NewClient(&goredis.Options{Addr: mr.Addr()}), "v1:")
	t.Cleanup(func() { _ = client.Close() })
	return &FeedService{
		rediscache:           client,
		followingCacheTTL:    ttl,
		followingCacheJitter: jitter,
	}
}

func TestFollowingCacheTTLWithJitter(t *testing.T) {
	f := &FeedService{
		followingCacheTTL:    60 * time.Second,
		followingCacheJitter: 10 * time.Second,
	}

	min, max := 60*time.Second, 60*time.Second
	for i := 0; i < 10000; i++ {
		ttl := f.followingCacheTTLWithJitter()
		if ttl < 50*time.Second || ttl > 70*time.Second {
			t.Fatalf("ttl %v out of [50s, 70s]", ttl)
		}
		if ttl < min {
			min = ttl
		}
		if ttl > max {
			max = ttl
		}
	}

	// 10000 次采样下极值应接近边界；若不接近说明抖动没有生效。
	if min > 59*time.Second || max < 61*time.Second {
		t.Fatalf("jitter not effective: min=%v max=%v", min, max)
	}
}

func TestFollowingCacheTTLDefaultsAndFloor(t *testing.T) {
	var zero FeedService
	if got := zero.followingCacheTTLWithJitter(); got != defaultFollowingCacheTTL {
		t.Fatalf("default ttl = %v, want %v", got, defaultFollowingCacheTTL)
	}

	noJitter := &FeedService{followingCacheTTL: 30 * time.Second}
	if got := noJitter.followingCacheTTLWithJitter(); got != 30*time.Second {
		t.Fatalf("no-jitter ttl = %v, want 30s", got)
	}

	// ttl 1ms ± 1ns 必定低于 1s 下限，应被抬到 1s。
	floor := &FeedService{followingCacheTTL: time.Millisecond, followingCacheJitter: time.Nanosecond}
	if got := floor.followingCacheTTLWithJitter(); got != time.Second {
		t.Fatalf("floor ttl = %v, want 1s", got)
	}
}

func TestFillFollowingFeedCacheSingleflightDedupesLoads(t *testing.T) {
	mr := miniredis.RunT(t)
	f := newTestFeedService(t, mr, 60*time.Second, 0)

	cacheKey := f.rediscache.Key("feed:listByFollowing:limit=10:accountID=1:before=0")
	want := ListByFollowingResponse{
		VideoList: []FeedVideoItem{{ID: 7, Title: "v7"}},
		NextTime:  123,
		HasMore:   true,
	}

	var loads int32
	load := func() (ListByFollowingResponse, error) {
		atomic.AddInt32(&loads, 1)
		time.Sleep(60 * time.Millisecond)
		return want, nil
	}

	const goroutines = 64
	var wg sync.WaitGroup
	results := make([]ListByFollowingResponse, goroutines)
	errs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = f.fillFollowingFeedCache(context.Background(), cacheKey, load)
		}(i)
	}
	wg.Wait()

	for i := 0; i < goroutines; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if len(results[i].VideoList) != 1 || results[i].VideoList[0].ID != 7 {
			t.Fatalf("goroutine %d: unexpected result %+v", i, results[i])
		}
	}
	if got := atomic.LoadInt32(&loads); got != 1 {
		t.Fatalf("load ran %d times, want 1", got)
	}

	// 后续请求应直接命中缓存，不再回源。
	if _, err := f.fillFollowingFeedCache(context.Background(), cacheKey, load); err != nil {
		t.Fatalf("cache hit: %v", err)
	}
	if got := atomic.LoadInt32(&loads); got != 1 {
		t.Fatalf("load ran %d times after cache hit, want 1", got)
	}

	if ttl := mr.TTL(cacheKey); ttl != 60*time.Second {
		t.Fatalf("cached ttl = %v, want 60s", ttl)
	}
}

func TestFillFollowingFeedCacheReloadsAfterExpiry(t *testing.T) {
	mr := miniredis.RunT(t)
	f := newTestFeedService(t, mr, 60*time.Second, 0)

	cacheKey := f.rediscache.Key("feed:listByFollowing:limit=10:accountID=2:before=0")
	var loads int32
	load := func() (ListByFollowingResponse, error) {
		n := atomic.AddInt32(&loads, 1)
		return ListByFollowingResponse{NextTime: int64(n)}, nil
	}

	first, err := f.fillFollowingFeedCache(context.Background(), cacheKey, load)
	if err != nil {
		t.Fatalf("first fill: %v", err)
	}
	if first.NextTime != 1 {
		t.Fatalf("first NextTime = %d, want 1", first.NextTime)
	}

	mr.FastForward(61 * time.Second)

	second, err := f.fillFollowingFeedCache(context.Background(), cacheKey, load)
	if err != nil {
		t.Fatalf("second fill: %v", err)
	}
	if second.NextTime != 2 {
		t.Fatalf("second NextTime = %d, want 2", second.NextTime)
	}
	if got := atomic.LoadInt32(&loads); got != 2 {
		t.Fatalf("load ran %d times, want 2", got)
	}
}

func TestFillFollowingFeedCacheAppliesJitter(t *testing.T) {
	mr := miniredis.RunT(t)
	f := newTestFeedService(t, mr, 60*time.Second, 10*time.Second)

	cacheKey := f.rediscache.Key("feed:listByFollowing:limit=10:accountID=3:before=0")
	if _, err := f.fillFollowingFeedCache(context.Background(), cacheKey, func() (ListByFollowingResponse, error) {
		return ListByFollowingResponse{}, nil
	}); err != nil {
		t.Fatalf("fill: %v", err)
	}

	ttl := mr.TTL(cacheKey)
	if ttl < 50*time.Second || ttl > 70*time.Second {
		t.Fatalf("cached ttl = %v, want within [50s, 70s]", ttl)
	}
}

package redis

import (
	"context"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestIncrementHotOnceDedupesByEventID(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	c := &Client{rdb: rdb, keyPrefix: "v1:"}

	ctx := context.Background()
	dedupe := "v1:event:popularity:e1"
	zset := "v1:hot:video:1m:202612011200"

	applied, err := c.IncrementHotOnce(ctx, dedupe, zset, "7", 3, time.Hour, 2*time.Hour)
	if err != nil {
		t.Fatalf("first increment: %v", err)
	}
	if !applied {
		t.Fatal("first increment should apply")
	}

	applied, err = c.IncrementHotOnce(ctx, dedupe, zset, "7", 3, time.Hour, 2*time.Hour)
	if err != nil {
		t.Fatalf("duplicate increment: %v", err)
	}
	if applied {
		t.Fatal("duplicate event must not apply")
	}

	score, err := mr.ZScore(zset, "7")
	if err != nil {
		t.Fatalf("zscore: %v", err)
	}
	if score != 3 {
		t.Fatalf("score = %v, want 3", score)
	}

	applied, err = c.IncrementHotOnce(ctx, "v1:event:popularity:e2", zset, "7", 2, time.Hour, 2*time.Hour)
	if err != nil {
		t.Fatalf("second event: %v", err)
	}
	if !applied {
		t.Fatal("a new event must apply")
	}
	score, _ = mr.ZScore(zset, "7")
	if score != 5 {
		t.Fatalf("score = %v, want 5", score)
	}
	if ttl := mr.TTL(dedupe); ttl <= 0 {
		t.Fatalf("dedupe ttl = %v, want >0", ttl)
	}
}

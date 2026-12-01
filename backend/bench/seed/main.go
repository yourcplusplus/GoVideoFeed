// Command seed builds the fixed benchmark dataset described in HANDOFF §7:
// 100 users / 1000 videos / 20 follows per user. It also writes account tokens
// (JWTs expire after 15 minutes) and a hash of the logical dataset.
//
// Usage (from backend/):
//
//	export JWT_SECRET=feedsystem-dev-secret-key   # must match the API process
//	go run ./bench/seed -reset
//	go run ./bench/seed -tokens-only              # refresh tokens mid-run
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"

	"feedsystem_video_go/internal/account"
	"feedsystem_video_go/internal/auth"
	"feedsystem_video_go/internal/config"
	"feedsystem_video_go/internal/db"
	"feedsystem_video_go/internal/social"
	"feedsystem_video_go/internal/video"
)

const (
	benchPassword = "bench-pass"
	// 固定基准时间，保证每次重建的数据集完全一致；S5 发布的视频用 now()，一定比它新。
	seedBaseTime = "2026-11-30T00:00:00Z"
)

func main() {
	var (
		configPath = flag.String("config", "configs/config.compose-local.yaml", "config file path")
		users      = flag.Int("users", 100, "number of accounts")
		videos     = flag.Int("videos", 1000, "number of videos")
		follows    = flag.Int("follows", 20, "follows per user")
		reset      = flag.Bool("reset", false, "truncate benchmark tables before seeding")
		tokensOnly = flag.Bool("tokens-only", false, "only refresh account tokens and tokens file")
		out        = flag.String("out", "bench/tokens.txt", "tokens output file")
		hashOut    = flag.String("hash-out", "bench/dataset.sha256", "dataset hash output file")
	)
	flag.Parse()

	if *users <= 0 || *videos <= 0 || *follows < 0 || *follows >= *users {
		log.Fatalf("invalid sizes: users=%d videos=%d follows=%d", *users, *videos, *follows)
	}
	if os.Getenv("JWT_SECRET") == "" {
		log.Fatal("JWT_SECRET is not set; it must match the API process, otherwise tokens are rejected")
	}

	cfg, usedDefault, err := config.LoadLocalDev(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if usedDefault {
		log.Fatalf("config file %s not found", *configPath)
	}

	gdb, err := db.NewDB(cfg.Database)
	if err != nil {
		log.Fatalf("connect database: %v", err)
	}
	if err := db.AutoMigrate(gdb); err != nil {
		log.Fatalf("auto migrate: %v", err)
	}

	if *tokensOnly {
		refreshTokens(gdb, *users, *out)
		return
	}

	if !*reset {
		var count int64
		if err := gdb.Model(&account.Account{}).Count(&count).Error; err != nil {
			log.Fatalf("count accounts: %v", err)
		}
		if count > 0 {
			log.Fatalf("accounts table is not empty (%d rows); pass -reset to rebuild the dataset", count)
		}
	} else {
		truncateAll(gdb)
	}

	hash := seed(gdb, *users, *videos, *follows)
	writeTokens(gdb, *users, *out)
	writeFile(*hashOut, []byte(hash+"\n"))
	fmt.Printf("seeded users=%d videos=%d follows=%d\n", *users, *videos, *follows)
	fmt.Printf("dataset hash: %s\n", hash)
	fmt.Printf("tokens: %s\n", *out)
}

func seed(gdb *gorm.DB, users, videos, follows int) string {
	base, err := time.Parse(time.RFC3339, seedBaseTime)
	if err != nil {
		log.Fatalf("parse seed base time: %v", err)
	}
	passwordHash, err := bcrypt.GenerateFromPassword([]byte(benchPassword), bcrypt.DefaultCost)
	if err != nil {
		log.Fatalf("hash password: %v", err)
	}

	accounts := make([]account.Account, 0, users)
	for i := 1; i <= users; i++ {
		username := fmt.Sprintf("bench_user_%03d", i)
		token, err := auth.GenerateToken(uint(i), username)
		if err != nil {
			log.Fatalf("generate token for %s: %v", username, err)
		}
		accounts = append(accounts, account.Account{
			ID:       uint(i),
			Username: username,
			Password: string(passwordHash),
			Token:    token,
			Bio:      "bench account",
		})
	}
	if err := gdb.CreateInBatches(&accounts, 100).Error; err != nil {
		log.Fatalf("insert accounts: %v", err)
	}

	vids := make([]video.Video, 0, videos)
	for i := 1; i <= videos; i++ {
		authorID := uint((i-1)%users) + 1
		likes := int64((i * 37) % 500)
		vids = append(vids, video.Video{
			ID:          uint(i),
			AuthorID:    authorID,
			Username:    accounts[authorID-1].Username,
			Title:       fmt.Sprintf("bench video %04d", i),
			Description: fmt.Sprintf("bench description %04d", i),
			PlayURL:     fmt.Sprintf("https://bench.local/play/%04d.mp4", i),
			CoverURL:    fmt.Sprintf("https://bench.local/cover/%04d.jpg", i),
			CreateTime:  base.Add(-time.Duration(i) * time.Minute),
			LikesCount:  likes,
			Popularity:  likes * 3,
		})
	}
	if err := gdb.CreateInBatches(&vids, 500).Error; err != nil {
		log.Fatalf("insert videos: %v", err)
	}

	var socials []social.Social
	for u := 1; u <= users; u++ {
		for k := 1; k <= follows; k++ {
			vlogger := ((u-1+k*7)%users+users)%users + 1
			if vlogger == u {
				continue
			}
			socials = append(socials, social.Social{FollowerID: uint(u), VloggerID: uint(vlogger)})
		}
	}
	if err := gdb.CreateInBatches(&socials, 500).Error; err != nil {
		log.Fatalf("insert socials: %v", err)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "base=%s\nusers=%d videos=%d follows=%d\n", seedBaseTime, users, len(vids), len(socials))
	for _, a := range accounts {
		fmt.Fprintf(&b, "u,%d,%s\n", a.ID, a.Username)
	}
	for _, v := range vids {
		fmt.Fprintf(&b, "v,%d,%d,%d,%d\n", v.ID, v.AuthorID, v.CreateTime.Unix(), v.LikesCount)
	}
	for _, s := range socials {
		fmt.Fprintf(&b, "f,%d,%d\n", s.FollowerID, s.VloggerID)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

func writeTokens(gdb *gorm.DB, users int, path string) {
	var accounts []account.Account
	if err := gdb.Order("id asc").Limit(users).Find(&accounts).Error; err != nil {
		log.Fatalf("load accounts: %v", err)
	}
	var lines []string
	for _, a := range accounts {
		if a.Token == "" {
			token, err := auth.GenerateToken(a.ID, a.Username)
			if err != nil {
				log.Fatalf("generate token for %s: %v", a.Username, err)
			}
			if err := gdb.Model(&account.Account{}).Where("id = ?", a.ID).Update("token", token).Error; err != nil {
				log.Fatalf("update token for %s: %v", a.Username, err)
			}
			a.Token = token
		}
		lines = append(lines, fmt.Sprintf("%d,%s,%s", a.ID, a.Username, a.Token))
	}
	writeFile(path, []byte(strings.Join(lines, "\n")+"\n"))
}

func refreshTokens(gdb *gorm.DB, users int, path string) {
	var accounts []account.Account
	if err := gdb.Order("id asc").Limit(users).Find(&accounts).Error; err != nil {
		log.Fatalf("load accounts: %v", err)
	}
	var lines []string
	for _, a := range accounts {
		token, err := auth.GenerateToken(a.ID, a.Username)
		if err != nil {
			log.Fatalf("generate token for %s: %v", a.Username, err)
		}
		if err := gdb.Model(&account.Account{}).Where("id = ?", a.ID).Update("token", token).Error; err != nil {
			log.Fatalf("update token for %s: %v", a.Username, err)
		}
		lines = append(lines, fmt.Sprintf("%d,%s,%s", a.ID, a.Username, token))
	}
	writeFile(path, []byte(strings.Join(lines, "\n")+"\n"))
	log.Printf("refreshed %d tokens into %s", len(lines), path)
}

func truncateAll(gdb *gorm.DB) {
	// 顺序不重要（无外键），但先删关联表便于排查。
	tables := []string{
		"video_tags", "tags", "comments", "likes", "socials",
		"outbox_msgs", "processed_events", "videos", "messages", "notifications", "accounts",
	}
	for _, t := range tables {
		if err := gdb.Exec("TRUNCATE TABLE " + t).Error; err != nil {
			log.Fatalf("truncate %s: %v", t, err)
		}
	}
}

func writeFile(path string, data []byte) {
	if dir := strings.TrimSuffix(path, "/"); dir != "" {
		if idx := strings.LastIndex(path, "/"); idx > 0 {
			if err := os.MkdirAll(path[:idx], 0o755); err != nil {
				log.Fatalf("create dir for %s: %v", path, err)
			}
		}
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		log.Fatalf("write %s: %v", path, err)
	}
}

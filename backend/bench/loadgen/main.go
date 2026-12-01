// Command loadgen publishes deterministic events for the S6 fault-injection test.
//
//	go run ./bench/loadgen -mode like -count 1000 -dup 2
//	go run ./bench/loadgen -mode comment -count 200 -dup 2
//	go run ./bench/loadgen -mode popularity -count 200 -dup 2
//
// -dup publishes the same event_id multiple times to exercise idempotency.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"feedsystem_video_go/internal/config"

	amqp "github.com/rabbitmq/amqp091-go"
)

type event struct {
	EventID    string    `json:"event_id"`
	Action     string    `json:"action,omitempty"`
	UserID     uint      `json:"user_id,omitempty"`
	VideoID    uint      `json:"video_id,omitempty"`
	Change     int64     `json:"change,omitempty"`
	Username   string    `json:"username,omitempty"`
	AuthorID   uint      `json:"author_id,omitempty"`
	Content    string    `json:"content,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

func main() {
	var (
		configPath = flag.String("config", "configs/config.compose-local.yaml", "config file path")
		mode       = flag.String("mode", "like", "like | comment | popularity")
		count      = flag.Int("count", 1000, "number of unique events")
		dup        = flag.Int("dup", 1, "copies per event (same event_id)")
		rate       = flag.Float64("rate", 0, "events per second; 0 = unlimited")
		runID      = flag.String("run-id", fmt.Sprintf("%d", time.Now().Unix()), "event id prefix")
	)
	flag.Parse()

	if *count <= 0 || *dup <= 0 {
		log.Fatalf("count and dup must be positive")
	}

	exchange, routingKey, ok := route(*mode)
	if !ok {
		log.Fatalf("unknown mode %q", *mode)
	}

	cfg, usedDefault, err := config.LoadLocalDev(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if usedDefault {
		log.Fatalf("config file %s not found", *configPath)
	}
	url := fmt.Sprintf("amqp://%s:%s@%s:%d/",
		cfg.RabbitMQ.Username, cfg.RabbitMQ.Password, cfg.RabbitMQ.Host, cfg.RabbitMQ.Port)
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("connect rabbitmq: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("open channel: %v", err)
	}
	defer ch.Close()

	if err := ch.ExchangeDeclarePassive(exchange, "topic", true, false, false, false, nil); err != nil {
		log.Fatalf("exchange %s: %v (is the API/worker running?)", exchange, err)
	}

	ctx := context.Background()
	published := 0
	start := time.Now()
	for i := 0; i < *count; i++ {
		evt := buildEvent(*mode, *runID, i)
		body, err := json.Marshal(evt)
		if err != nil {
			log.Fatalf("marshal: %v", err)
		}
		for j := 0; j < *dup; j++ {
			pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := ch.PublishWithContext(pubCtx, exchange, routingKey, false, false, amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent,
				Timestamp:    time.Now(),
				Body:         body,
			})
			cancel()
			if err != nil {
				log.Fatalf("publish after %d: %v", published, err)
			}
			published++
		}
		if *rate > 0 {
			time.Sleep(time.Duration(float64(time.Second) / *rate))
		}
		if published%1000 == 0 {
			fmt.Fprintf(os.Stderr, "published %d\n", published)
		}
	}

	fmt.Printf("mode=%s unique=%d dup=%d published=%d elapsed=%s\n",
		*mode, *count, *dup, published, time.Since(start).Round(time.Millisecond))
}

func buildEvent(mode, runID string, i int) event {
	id := fmt.Sprintf("%s-%s-%06d", runID, mode, i)
	switch mode {
	case "like":
		return event{
			EventID: id, Action: "like",
			UserID: uint(i%100 + 1), VideoID: uint((i/100)%1000 + 1),
			OccurredAt: time.Now().UTC(),
		}
	case "comment":
		return event{
			EventID: id, Action: "publish",
			Username: fmt.Sprintf("bench_user_%03d", i%100+1),
			VideoID:  uint(i%1000 + 1), AuthorID: uint(i%100 + 1),
			Content:    fmt.Sprintf("s6 comment %s %06d", runID, i),
			OccurredAt: time.Now().UTC(),
		}
	case "popularity":
		return event{
			EventID: id, VideoID: uint(i%1000 + 1), Change: 1,
			OccurredAt: time.Now().UTC(),
		}
	}
	return event{}
}

func route(mode string) (string, string, bool) {
	switch mode {
	case "like":
		return "like.events", "like.like", true
	case "comment":
		return "comment.events", "comment.publish", true
	case "popularity":
		return "video.popularity.events", "video.popularity.update", true
	}
	return "", "", false
}

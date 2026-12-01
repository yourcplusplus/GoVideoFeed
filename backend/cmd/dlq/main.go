// Command dlq lists or replays messages from a per-queue dead-letter queue.
//
//	list:   go run ./cmd/dlq -queue like.events.dlx -list -limit 20
//	replay: go run ./cmd/dlq -queue like.events.dlx -replay -limit 1000
//
// Origin exchange/routing key are read from x-original-exchange /
// x-original-routing-key headers (set by the consumer when dead-lettering).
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

func main() {
	var (
		configPath = flag.String("config", "configs/config.compose-local.yaml", "config file path")
		queue      = flag.String("queue", "", "DLQ name, e.g. like.events.dlx")
		list       = flag.Bool("list", false, "print messages without consuming them")
		replay     = flag.Bool("replay", false, "republish messages to their original exchange/routing key")
		limit      = flag.Int("limit", 100, "max messages to process")
		exchange   = flag.String("exchange", "", "override original exchange")
		routingKey = flag.String("routing-key", "", "override original routing key")
	)
	flag.Parse()

	if *queue == "" || (!*list && !*replay) || (*list && *replay) {
		flag.Usage()
		os.Exit(2)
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

	if _, err := ch.QueueDeclarePassive(*queue, true, false, false, false, nil); err != nil {
		log.Fatalf("queue %s: %v", *queue, err)
	}

	processed := 0
	for processed < *limit {
		d, ok, err := ch.Get(*queue, false)
		if err != nil {
			log.Fatalf("get: %v", err)
		}
		if !ok {
			break
		}
		processed++

		if *list {
			out := map[string]any{
				"exchange":    d.Exchange,
				"routing_key": d.RoutingKey,
				"headers":     d.Headers,
				"body":        string(d.Body),
			}
			b, _ := json.Marshal(out)
			fmt.Println(string(b))
			_ = d.Nack(false, true) // requeue
			continue
		}

		ex, rk := origin(d, *exchange, *routingKey)
		if ex == "" || rk == "" {
			_ = d.Nack(false, true)
			log.Fatalf("message has no origin exchange/routing key; pass -exchange and -routing-key")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = ch.PublishWithContext(ctx, ex, rk, false, false, amqp.Publishing{
			ContentType:  contentType(d.ContentType),
			DeliveryMode: amqp.Persistent,
			Timestamp:    time.Now(),
			Headers:      d.Headers,
			Body:         d.Body,
		})
		cancel()
		if err != nil {
			_ = d.Nack(false, true)
			log.Fatalf("republish to %s/%s: %v", ex, rk, err)
		}
		_ = d.Ack(false)
	}

	fmt.Printf("queue=%s processed=%d mode=%s\n", *queue, processed, mode(*list))
}

func origin(d amqp.Delivery, overrideExchange, overrideRoutingKey string) (string, string) {
	if overrideExchange != "" && overrideRoutingKey != "" {
		return overrideExchange, overrideRoutingKey
	}
	ex, _ := d.Headers["x-original-exchange"].(string)
	rk, _ := d.Headers["x-original-routing-key"].(string)
	if ex != "" && rk != "" {
		return ex, rk
	}
	// Fallback: broker-side dead-lettering stores origin in x-death.
	if deaths, ok := d.Headers["x-death"].([]interface{}); ok && len(deaths) > 0 {
		if death, ok := deaths[0].(amqp.Table); ok {
			if ex == "" {
				ex, _ = death["exchange"].(string)
			}
			if rk == "" {
				if rks, ok := death["routing-keys"].([]interface{}); ok && len(rks) > 0 {
					rk, _ = rks[0].(string)
				}
			}
			return ex, rk
		}
	}
	return ex, rk
}

func contentType(ct string) string {
	if ct == "" {
		return "application/json"
	}
	return ct
}

func mode(list bool) string {
	if list {
		return "list"
	}
	return "replay"
}

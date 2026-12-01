package rabbitmq

import (
	"context"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	DLXExchange   = "dlx.events"
	RetryExchange = "retry.events"
	MaxRetryCount = 3
)

// RetryDelays 是三次重试的退避梯度；由 retry queue 的 x-message-ttl 实现。
var RetryDelays = []time.Duration{
	1 * time.Second,
	5 * time.Second,
	15 * time.Second,
}

// DeclareDLX 声明死信交换机，并为 queueName 建一个只接收本队列死信的 DLQ。
// 主队列必须设置 x-dead-letter-routing-key=queueName，否则 broker 侧死信会按原始
// routing key 路由，导致多个 DLQ 串信（这是原实现的 bug）。
func DeclareDLX(ch *amqp.Channel, queueName string) error {
	if ch == nil || queueName == "" {
		return nil
	}
	if err := ch.ExchangeDeclare(
		DLXExchange, "topic", true, false, false, false, nil,
	); err != nil {
		return err
	}
	dlxQueue := queueName + ".dlx"
	if _, err := ch.QueueDeclare(
		dlxQueue, true, false, false, false, nil,
	); err != nil {
		return err
	}
	if err := ch.QueueBind(dlxQueue, queueName, DLXExchange, false, nil); err != nil {
		return err
	}
	log.Printf("DLX ready: exchange=%s queue=%s routing_key=%s", DLXExchange, dlxQueue, queueName)
	return nil
}

// DeclareRetryQueues 为 queueName 声明 3 个分级 TTL 重试队列。
// 消息在重试队列过期后经默认交换机回到原队列。
func DeclareRetryQueues(ch *amqp.Channel, queueName string) error {
	if ch == nil || queueName == "" {
		return nil
	}
	if err := ch.ExchangeDeclare(
		RetryExchange, "topic", true, false, false, false, nil,
	); err != nil {
		return err
	}
	for i, delay := range RetryDelays {
		routingKey := fmt.Sprintf("%s.retry.%d", queueName, i)
		args := amqp.Table{
			"x-message-ttl":             int64(delay / time.Millisecond),
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": queueName,
		}
		if _, err := ch.QueueDeclare(routingKey, true, false, false, false, args); err != nil {
			return err
		}
		if err := ch.QueueBind(routingKey, routingKey, RetryExchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

// RetryRoutingKey 根据下一次重试次数（1-based）选择退避梯度。
func RetryRoutingKey(queueName string, attempt int) string {
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(RetryDelays) {
		idx = len(RetryDelays) - 1
	}
	return fmt.Sprintf("%s.retry.%d", queueName, idx)
}

// HeaderRetryCount 读取应用层重试次数；requeue 不会产生 x-death，因此不能依赖它。
func HeaderRetryCount(d amqp.Delivery) int {
	v, ok := d.Headers["x-retry-count"]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	case string:
		var parsed int
		if _, err := fmt.Sscanf(n, "%d", &parsed); err == nil {
			return parsed
		}
	}
	return 0
}

// PublishRetry 把失败消息投递到对应退避梯度的重试队列。
func PublishRetry(ctx context.Context, ch *amqp.Channel, queueName string, attempt int, d amqp.Delivery) error {
	headers := copyHeaders(d.Headers)
	rememberOrigin(headers, d)
	headers["x-retry-count"] = int32(attempt)
	return publishCopy(ctx, ch, RetryExchange, RetryRoutingKey(queueName, attempt), headers, d)
}

// PublishDLQ 把超过重试上限或永久失败的消息投递到本队列的 DLQ。
func PublishDLQ(ctx context.Context, ch *amqp.Channel, queueName string, d amqp.Delivery, reason string) error {
	headers := copyHeaders(d.Headers)
	rememberOrigin(headers, d)
	headers["x-dlq-reason"] = truncate(reason, 200)
	return publishCopy(ctx, ch, DLXExchange, queueName, headers, d)
}

// rememberOrigin 保留第一次投递的 exchange/routing key，供 DLQ 重放使用。
// 重试消息回到主队列后 d.Exchange 会变成默认交换机，必须沿用已有 header。
func rememberOrigin(headers amqp.Table, d amqp.Delivery) {
	if _, ok := headers["x-original-exchange"]; ok {
		return
	}
	headers["x-original-exchange"] = d.Exchange
	headers["x-original-routing-key"] = d.RoutingKey
}

func publishCopy(ctx context.Context, ch *amqp.Channel, exchange, routingKey string, headers amqp.Table, d amqp.Delivery) error {
	if ch == nil {
		return fmt.Errorf("channel is not initialized")
	}
	contentType := d.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	return ch.PublishWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  contentType,
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now(),
		Headers:      headers,
		Body:         d.Body,
	})
}

func copyHeaders(src amqp.Table) amqp.Table {
	dst := make(amqp.Table, len(src)+2)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// GetRetryCount 保留旧接口：从 x-death 提取重试次数。仅在真正的死信链路
// （reject requeue=false / TTL 过期）下才有值；requeue 不会增加 x-death。
func GetRetryCount(d amqp.Delivery) int {
	deaths, ok := d.Headers["x-death"].([]interface{})
	if !ok || len(deaths) == 0 {
		return 0
	}
	death, ok := deaths[0].(amqp.Table)
	if !ok {
		return 0
	}
	count, ok := death["count"].(int64)
	if !ok {
		return 0
	}
	return int(count)
}

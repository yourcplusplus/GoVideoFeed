package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"feedsystem_video_go/internal/middleware/rabbitmq"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Handler 处理一条消息。返回 nil 表示成功；返回普通 error 视为瞬时错误，
// 由统一消费者按 x-retry-count 重试；返回 Permanent(err) 直接进 DLQ。
type Handler func(ctx context.Context, body []byte) error

// BatchHandler 处理一批消息，返回与 deliveries 等长的逐条结果。
// nil = Ack；普通 error = 重试；Permanent(err) = DLQ。
type BatchHandler func(ctx context.Context, deliveries []amqp.Delivery) []error

const (
	handlerTimeout      = 10 * time.Second
	batchHandlerTimeout = 30 * time.Second
	publishTimeout      = 3 * time.Second
)

type PermanentError struct{ err error }

func (e *PermanentError) Error() string { return e.err.Error() }
func (e *PermanentError) Unwrap() error { return e.err }

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{err: err}
}

func IsPermanent(err error) bool {
	var p *PermanentError
	return errors.As(err, &p)
}

type consumerStats struct {
	processed     atomic.Int64
	retried       atomic.Int64
	deadLettered  atomic.Int64
	injectedFails atomic.Int64
}

var stats consumerStats

// ConsumerSnapshot 供日志/测试读取；M3 接 Prometheus 时替换为导出指标。
func ConsumerSnapshot() (processed, retried, deadLettered, injected int64) {
	return stats.processed.Load(), stats.retried.Load(), stats.deadLettered.Load(), stats.injectedFails.Load()
}

var (
	failRateOnce sync.Once
	failRate     float64
)

// injectedFailureRate 读取 env-gated 的 FAIL_RATE（0–1，默认 0）。
// 这是 S6 故障注入钩子，生产环境不应设置。
func injectedFailureRate() float64 {
	failRateOnce.Do(func() {
		raw := os.Getenv("FAIL_RATE")
		if raw == "" {
			return
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || v <= 0 {
			return
		}
		if v > 1 {
			v = 1
		}
		failRate = v
	})
	return failRate
}

// RunConsumer 是单条消费循环：手动 Ack、瞬时错误进 TTL 重试队列、
// 超过上限或永久错误进 per-queue DLQ。
func RunConsumer(ctx context.Context, ch *amqp.Channel, queue string, handler Handler) error {
	if ch == nil {
		return errors.New("channel is not initialized")
	}
	if queue == "" {
		return errors.New("queue is required")
	}
	if handler == nil {
		return errors.New("handler is required")
	}

	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("deliveries channel closed")
			}
			handleDelivery(ctx, ch, queue, handler, d)
		}
	}
}

// RunBatchConsumer 是批量消费循环：按 maxBatch/flushEvery 聚合消息，
// 单次事务提交后统一 Ack，把 MySQL 的 commit fsync 成本摊薄。
func RunBatchConsumer(ctx context.Context, ch *amqp.Channel, queue string, maxBatch int, flushEvery time.Duration, handler BatchHandler) error {
	if ch == nil {
		return errors.New("channel is not initialized")
	}
	if queue == "" {
		return errors.New("queue is required")
	}
	if handler == nil {
		return errors.New("handler is required")
	}
	if maxBatch <= 0 {
		maxBatch = 50
	}
	if flushEvery <= 0 {
		flushEvery = 200 * time.Millisecond
	}

	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	batch := make([]amqp.Delivery, 0, maxBatch)
	timer := time.NewTimer(flushEvery)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		ds := batch
		batch = make([]amqp.Delivery, 0, maxBatch)
		processBatch(ctx, ch, queue, handler, ds)
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			for _, d := range batch {
				_ = d.Nack(false, true)
			}
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				flush()
				return errors.New("deliveries channel closed")
			}
			if len(batch) == 0 {
				timer.Reset(flushEvery)
			}
			batch = append(batch, d)
			if len(batch) >= maxBatch {
				flush()
			}
		case <-timer.C:
			flush()
		}
	}
}

func processBatch(ctx context.Context, ch *amqp.Channel, queue string, handler BatchHandler, ds []amqp.Delivery) {
	results := make([]error, len(ds))

	rate := injectedFailureRate()
	toProcess := make([]amqp.Delivery, 0, len(ds))
	indexes := make([]int, 0, len(ds))
	for i, d := range ds {
		if rate > 0 && rand.Float64() < rate {
			stats.injectedFails.Add(1)
			results[i] = fmt.Errorf("injected transient failure (FAIL_RATE=%v)", rate)
			continue
		}
		toProcess = append(toProcess, d)
		indexes = append(indexes, i)
	}

	if len(toProcess) > 0 {
		hctx, cancel := context.WithTimeout(ctx, batchHandlerTimeout)
		sub := handler(hctx, toProcess)
		cancel()
		if len(sub) != len(toProcess) {
			err := fmt.Errorf("batch handler returned %d results for %d messages", len(sub), len(toProcess))
			for _, i := range indexes {
				results[i] = err
			}
		} else {
			for j, err := range sub {
				results[indexes[j]] = err
			}
		}
	}

	for i, d := range ds {
		scheduleResult(ctx, ch, queue, d, results[i])
	}
}

func handleDelivery(ctx context.Context, ch *amqp.Channel, queue string, handler Handler, d amqp.Delivery) {
	if ctx.Err() != nil {
		_ = d.Nack(false, true)
		return
	}

	var err error
	if rate := injectedFailureRate(); rate > 0 && rand.Float64() < rate {
		stats.injectedFails.Add(1)
		err = fmt.Errorf("injected transient failure (FAIL_RATE=%v)", rate)
	} else {
		hctx, cancel := context.WithTimeout(ctx, handlerTimeout)
		err = handler(hctx, d.Body)
		cancel()
	}
	scheduleResult(ctx, ch, queue, d, err)
}

func scheduleResult(ctx context.Context, ch *amqp.Channel, queue string, d amqp.Delivery, err error) {
	if err == nil {
		stats.processed.Add(1)
		_ = d.Ack(false)
		return
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		_ = d.Nack(false, true)
		return
	}

	retryCount := rabbitmq.HeaderRetryCount(d)
	if IsPermanent(err) || retryCount >= rabbitmq.MaxRetryCount {
		pubCtx, cancel := context.WithTimeout(context.Background(), publishTimeout)
		pubErr := rabbitmq.PublishDLQ(pubCtx, ch, queue, d, err.Error())
		cancel()
		if pubErr != nil {
			log.Printf("%s: publish DLQ failed, requeue: %v", queue, pubErr)
			_ = d.Nack(false, true)
			return
		}
		stats.deadLettered.Add(1)
		log.Printf("%s: -> DLQ after %d retries: %v", queue, retryCount, err)
		_ = d.Ack(false)
		return
	}

	attempt := retryCount + 1
	pubCtx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	pubErr := rabbitmq.PublishRetry(pubCtx, ch, queue, attempt, d)
	cancel()
	if pubErr != nil {
		log.Printf("%s: publish retry failed, requeue: %v", queue, pubErr)
		_ = d.Nack(false, true)
		return
	}
	stats.retried.Add(1)
	log.Printf("%s: retry %d/%d in %s: %v", queue, attempt, rabbitmq.MaxRetryCount,
		rabbitmq.RetryDelays[min(attempt-1, len(rabbitmq.RetryDelays)-1)], err)
	_ = d.Ack(false)
}

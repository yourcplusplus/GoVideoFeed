package observability

import (
	"database/sql"
	"net/http"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "feed",
		Subsystem: "http",
		Name:      "requests_total",
		Help:      "Total HTTP requests by method, route and status.",
	}, []string{"method", "route", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "feed",
		Subsystem: "http",
		Name:      "request_duration_seconds",
		Help:      "HTTP request latency by method and route.",
		Buckets:   []float64{0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, []string{"method", "route"})

	CacheRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "feed",
		Subsystem: "cache",
		Name:      "requests_total",
		Help:      "Cache lookups by layer (l1/l2) and result (hit/miss/negative).",
	}, []string{"layer", "result"})

	DBDegraded = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "feed",
		Subsystem: "db",
		Name:      "degraded_total",
		Help:      "Requests degraded to MySQL because a cache layer failed.",
	}, []string{"op"})

	VideoShortfall = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "feed",
		Subsystem: "db",
		Name:      "video_shortfall_total",
		Help:      "Video IDs requested from MySQL but not found.",
	})

	VideoQueryErrors = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "feed",
		Subsystem: "db",
		Name:      "video_query_errors_total",
		Help:      "Batch video lookup failures.",
	})

	Goroutines = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed",
		Name:      "goroutines",
		Help:      "Current number of goroutines.",
	}, func() float64 { return float64(runtime.NumGoroutine()) })

	MQProcessed = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "mq", Name: "processed_total", Help: "Messages processed successfully.",
	}, func() float64 { p, _, _, _ := mqStats(); return float64(p) })

	MQRetried = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "mq", Name: "retried_total", Help: "Messages scheduled for retry.",
	}, func() float64 { _, r, _, _ := mqStats(); return float64(r) })

	MQDeadLettered = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "mq", Name: "dead_lettered_total", Help: "Messages sent to a DLQ.",
	}, func() float64 { _, _, d, _ := mqStats(); return float64(d) })

	MQInjected = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "mq", Name: "injected_failures_total", Help: "Injected faults (FAIL_RATE test hook).",
	}, func() float64 { _, _, _, i := mqStats(); return float64(i) })

	DBPoolOpen = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "db", Name: "pool_open_connections", Help: "Open MySQL connections.",
	}, func() float64 { return float64(dbStats().OpenConnections) })

	DBPoolInUse = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "db", Name: "pool_in_use_connections", Help: "MySQL connections in use.",
	}, func() float64 { return float64(dbStats().InUse) })

	DBPoolIdle = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "db", Name: "pool_idle_connections", Help: "Idle MySQL connections.",
	}, func() float64 { return float64(dbStats().Idle) })

	DBPoolWaits = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: "feed", Subsystem: "db", Name: "pool_wait_count", Help: "Total waits for a MySQL connection.",
	}, func() float64 { return float64(dbStats().WaitCount) })

	dbPool     atomic.Pointer[sql.DB]
	mqSnapshot atomic.Value // func() (processed, retried, deadLettered, injected int64)
)

// RegisterDBPool 让 /metrics 暴露连接池状态；进程启动时调用一次。
func RegisterDBPool(db *sql.DB) {
	if db != nil {
		dbPool.Store(db)
	}
}

// RegisterMQStats 注入 worker 的计数器快照函数，避免 observability 反向依赖 worker。
func RegisterMQStats(fn func() (processed, retried, deadLettered, injected int64)) {
	if fn != nil {
		mqSnapshot.Store(fn)
	}
}

func dbStats() sql.DBStats {
	db := dbPool.Load()
	if db == nil {
		return sql.DBStats{}
	}
	return db.Stats()
}

func mqStats() (int64, int64, int64, int64) {
	fn, ok := mqSnapshot.Load().(func() (int64, int64, int64, int64))
	if !ok || fn == nil {
		return 0, 0, 0, 0
	}
	return fn()
}

// HTTPMetrics 记录 method/route/status 维度；route 用 Gin 的 FullPath，
// 避免把具体路径参数打散成高基数标签。
func HTTPMetrics() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}
		status := strconv.Itoa(c.Writer.Status())
		HTTPRequestsTotal.WithLabelValues(c.Request.Method, route, status).Inc()
		HTTPRequestDuration.WithLabelValues(c.Request.Method, route).Observe(time.Since(start).Seconds())
	}
}

// MetricsHandler 供 Gin 路由挂载 /metrics。
func MetricsHandler() gin.HandlerFunc {
	return gin.WrapH(promhttp.Handler())
}

// MetricsMuxHandler 供 pprof/worker HTTP server 挂载 /metrics。
func MetricsMuxHandler() http.Handler {
	return promhttp.Handler()
}

package rabbitmq

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRetryRoutingKey(t *testing.T) {
	cases := []struct {
		attempt int
		want    string
	}{
		{1, "like.events.retry.0"},
		{2, "like.events.retry.1"},
		{3, "like.events.retry.2"},
		{4, "like.events.retry.2"},
		{0, "like.events.retry.0"},
	}
	for _, tc := range cases {
		if got := RetryRoutingKey("like.events", tc.attempt); got != tc.want {
			t.Fatalf("attempt %d: got %s, want %s", tc.attempt, got, tc.want)
		}
	}
}

func TestHeaderRetryCount(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  int
	}{
		{"missing", nil, 0},
		{"int", 2, 2},
		{"int32", int32(3), 3},
		{"int64", int64(4), 4},
		{"float64", float64(1), 1},
		{"string", "5", 5},
	}
	for _, tc := range cases {
		d := amqp.Delivery{Headers: amqp.Table{}}
		if tc.value != nil {
			d.Headers["x-retry-count"] = tc.value
		}
		if got := HeaderRetryCount(d); got != tc.want {
			t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestRetryDelays(t *testing.T) {
	if len(RetryDelays) != MaxRetryCount {
		t.Fatalf("retry delays = %d, want %d", len(RetryDelays), MaxRetryCount)
	}
}

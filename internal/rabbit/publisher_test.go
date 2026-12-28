package rabbit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	amqp "github.com/rabbitmq/amqp091-go"
	"rabbit-log-writer/internal/metrics"
	"rabbit-log-writer/internal/queue"
)

type testQueue struct {
	queue.Queue
	input chan string
	ack   chan string
}

func (q testQueue) Next(ctx context.Context) (string, func() error, error) {
	select {
	case <-ctx.Done():
		return "", nil, ctx.Err()
	case msg := <-q.input:
		return msg, func() error { q.ack <- msg; return nil }, nil
	}
}

func TestReconnectIdleAndRetryPending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	q := testQueue{input: make(chan string, 2), ack: make(chan string, 4)}
	m := metrics.New("master")
	p := Publisher{QueueName: "test", PublishInterval: time.Millisecond, Metrics: m}
	connClosed := make(chan *amqp.Error)
	channelClosed := make(chan *amqp.Error)
	attempts := make(chan int, 10)
	sends := make(chan string, 6)
	n := 0
	dial := func() (*session, error) {
		n++
		attempts <- n
		if n == 1 {
			return nil, errors.New("offline")
		}
		s := &session{close: func() {}, publish: func(_ context.Context, msg amqp.Publishing) error {
			sends <- strings.SplitN(string(msg.Body), "] ", 2)[1]
			if n == 4 {
				return errors.New("broken connection")
			}
			return nil
		}}
		if n == 2 {
			s.connDone = connClosed
		}
		if n == 3 {
			s.chDone = channelClosed
		}
		return s, nil
	}
	stopped := make(chan error, 1)
	go func() { stopped <- p.run(ctx, q, dial) }()
	wait := func(i int) {
		t.Helper()
		select {
		case got := <-attempts:
			if got != i {
				t.Fatalf("dial %d, want %d", got, i)
			}
		case <-ctx.Done():
			t.Fatalf("no dial %d", i)
		}
	}
	wait(1)
	wait(2)
	close(connClosed)
	wait(3)
	close(channelClosed)
	wait(4)
	q.input <- "first"
	q.input <- "second"
	wait(5)
	check := func(ch chan string, want string) {
		t.Helper()
		select {
		case got := <-ch:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s", want)
		}
	}
	check(sends, "first")
	check(sends, "first")
	check(sends, "second")
	check(q.ack, "first")
	check(q.ack, "second")
	gauge := func(want float64) {
		var value dto.Metric
		if err := m.RabbitConnected.Write(&value); err != nil || value.GetGauge().GetValue() != want {
			t.Fatalf("gauge %v want %v", value.GetGauge(), want)
		}
	}
	gauge(1)
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("publisher did not stop")
	}
	gauge(0)
}

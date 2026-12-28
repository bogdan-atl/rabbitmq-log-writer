package rabbit

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"rabbit-log-writer/internal/config"
	"rabbit-log-writer/internal/metrics"
	"rabbit-log-writer/internal/queue"
)

type Publisher struct {
	Config            config.RabbitConfig
	QueueName         string
	PublishInterval   time.Duration
	DropLogEvery      uint64
	TimestampLocation *time.Location
	Metrics           *metrics.Metrics
}

type session struct {
	connDone, chDone <-chan *amqp.Error
	publish          func(context.Context, amqp.Publishing) error
	close            func()
}

func (p Publisher) dial() (*session, error) {
	tlsCfg, err := p.Config.TLSConfig()
	if err != nil {
		return nil, err
	}
	conn, err := amqp.DialTLS(p.Config.AMQPURI(), tlsCfg)
	if err != nil {
		return nil, err
	}
	closeConn := func() { _ = conn.CloseDeadline(time.Now().Add(3 * time.Second)) }
	ch, err := conn.Channel()
	if err != nil {
		closeConn()
		return nil, err
	}
	return &session{
		connDone: conn.NotifyClose(make(chan *amqp.Error, 1)),
		chDone:   ch.NotifyClose(make(chan *amqp.Error, 1)),
		publish: func(ctx context.Context, msg amqp.Publishing) error {
			return ch.PublishWithContext(ctx, "", p.QueueName, false, false, msg)
		},
		close: closeConn,
	}, nil
}

func (p Publisher) Run(ctx context.Context, q queue.Queue) error {
	return p.run(ctx, q, p.dial)
}

func (p Publisher) run(ctx context.Context, q queue.Queue, dial func() (*session, error)) error {
	if q == nil {
		return errors.New("rabbit publisher: queue is nil")
	}
	if p.QueueName == "" {
		return errors.New("rabbit publisher: QueueName is empty")
	}
	if p.PublishInterval <= 0 {
		p.PublishInterval = 5 * time.Second
	}
	if p.DropLogEvery == 0 {
		p.DropLogEvery = 1000
	}
	if p.TimestampLocation == nil {
		p.TimestampLocation = time.Local
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var deliveries <-chan queue.Delivery
	if p.Metrics != nil {
		p.Metrics.RabbitConnected.Set(0)
	}
	for ctx.Err() == nil {
		current, err := dial()
		if err != nil {
			if p.Metrics != nil {
				p.Metrics.RabbitConnectErrorsTotal.Inc()
			}
			log.Printf("rabbit connect error: %v; retry in %s", err, p.PublishInterval)
		} else {
			if p.Metrics != nil {
				p.Metrics.RabbitConnected.Set(1)
			}
			log.Printf("rabbit connected: %s:%d vhost=%s tls=%v queue=%s",
				p.Config.Host, p.Config.Port, p.Config.VHost, p.Config.TLS.Enabled, p.QueueName)
			if deliveries == nil {
				deliveries = queue.Read(ctx, q)
			}
			err = p.serve(ctx, current, deliveries)
			if p.Metrics != nil {
				p.Metrics.RabbitConnected.Set(0)
			}
			current.close()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("rabbit disconnected: %v; retry in %s", err, p.PublishInterval)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.PublishInterval):
		}
	}
	return ctx.Err()
}

func (p Publisher) serve(ctx context.Context, s *session, deliveries <-chan queue.Delivery) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-s.connDone:
			return fmt.Errorf("connection closed: %v", err)
		case err := <-s.chDone:
			return fmt.Errorf("channel closed: %v", err)
		case d, ok := <-deliveries:
			if !ok {
				return ctx.Err()
			}
			err := s.publish(ctx, amqp.Publishing{
				ContentType:  "text/plain",
				DeliveryMode: amqp.Persistent,
				Body:         []byte(withTimestamp(d.Message, p.TimestampLocation)),
				Timestamp:    time.Now(),
			})
			if err != nil {
				if p.Metrics != nil {
					p.Metrics.RabbitPublishErrorsTotal.Inc()
				}
				return fmt.Errorf("publish: %w", err)
			}
			if p.Metrics != nil {
				p.Metrics.RabbitPublishedTotal.Inc()
			}
			if err := d.Ack(); err != nil {
				log.Printf("queue ack error: %v", err)
			}
		}
	}
}

func withTimestamp(msg string, loc *time.Location) string {
	now := time.Now()
	if loc != nil {
		now = now.In(loc)
	}
	ts := now.Format("2006-01-02 15:04:05")
	return fmt.Sprintf("[%s] %s", ts, msg)
}

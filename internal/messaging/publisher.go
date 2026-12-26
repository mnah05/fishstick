package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/fishstick/internal/config"
	"github.com/rabbitmq/amqp091-go"
)

// Publisher is confined to one channel and one serial poll loop. Its
// confirmations cannot be consumed by a later session.
type Publisher struct {
	ch                *amqp091.Channel
	confirms          <-chan amqp091.Confirmation
	exchange, routing string
}

func (p *Publisher) Publish(ctx context.Context, body []byte) error {
	err := p.ch.PublishWithContext(ctx, p.exchange, p.routing, true, false, amqp091.Publishing{
		ContentType: "application/json", DeliveryMode: amqp091.Persistent, Body: body, Timestamp: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	select {
	case confirmation, ok := <-p.confirms:
		if !ok {
			return errors.New("RabbitMQ publisher confirmation channel closed")
		}
		if !confirmation.Ack {
			return errors.New("RabbitMQ rejected message")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func RunPublisher(ctx context.Context, logger *slog.Logger, cfg *config.RelayConfig, poll func(*Publisher)) error {
	b := broker{url: cfg.RabbitURL, exchange: cfg.Exchange, queue: cfg.Queue, routingKey: cfg.RoutingKey}
	return b.run(ctx, logger, func(s *session) (func() error, error) {
		if err := s.ch.Confirm(false); err != nil {
			return nil, fmt.Errorf("enable publisher confirms: %w", err)
		}
		pub := &Publisher{
			ch: s.ch, confirms: s.ch.NotifyPublish(make(chan amqp091.Confirmation, 1)),
			exchange: cfg.Exchange, routing: cfg.RoutingKey,
		}
		closed := s.ch.NotifyClose(make(chan *amqp091.Error, 1))
		logger.Info("relay started", "interval", cfg.Interval, "batch_size", cfg.BatchSize)
		return func() error {
			ticker := time.NewTicker(cfg.Interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case reason := <-closed:
					if reason != nil {
						return reason
					}
					return amqp091.ErrClosed
				case <-ticker.C:
					if s.ch.IsClosed() {
						return amqp091.ErrClosed
					}
					poll(pub)
				}
			}
		}, nil
	})
}

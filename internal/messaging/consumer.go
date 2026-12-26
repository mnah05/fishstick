package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/fishstick/internal/config"
	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"
)

// RunConsumer handles one dispatch at a time. The callback returns nil for
// missing or successfully processed runs and an error for redelivery.
func RunConsumer(ctx context.Context, logger *slog.Logger, cfg *config.WorkerConfig, workerID string, handle func(context.Context, uuid.UUID) error) error {
	b := broker{url: cfg.RabbitURL, exchange: cfg.Exchange, queue: cfg.Queue, routingKey: cfg.RoutingKey}
	return b.run(ctx, logger, func(s *session) (func() error, error) {
		if err := s.ch.Qos(cfg.Prefetch, 0, false); err != nil {
			return nil, fmt.Errorf("set consumer prefetch: %w", err)
		}
		deliveries, err := s.ch.Consume(s.queue, workerID, false, false, false, false, nil)
		if err != nil {
			return nil, fmt.Errorf("start consumer: %w", err)
		}
		logger.Info("worker started", "queue", s.queue, "worker_id", workerID)
		return func() error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case delivery, ok := <-deliveries:
					if !ok {
						return errors.New("RabbitMQ consumer stopped")
					}
					runID, err := DecodeDispatch(delivery.Body)
					if err != nil {
						logger.Error("decode dispatch message", "error", err)
						settleDelivery(logger, delivery, false, false)
						continue
					}
					err = handle(ctx, runID)
					settleDelivery(logger, delivery, err == nil, err != nil)
				}
			}
		}, nil
	})
}

func settleDelivery(logger *slog.Logger, delivery amqp091.Delivery, acknowledge, requeue bool) {
	var err error
	if acknowledge {
		err = delivery.Ack(false)
	} else {
		err = delivery.Nack(false, requeue)
	}
	if err != nil {
		logger.Error("settle RabbitMQ delivery", "acknowledge", acknowledge, "requeue", requeue, "error", err)
	}
}

package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

type session struct {
	conn  *amqp091.Connection
	ch    *amqp091.Channel
	queue string
}

type broker struct {
	url, exchange, queue, routingKey string
}

// run keeps the first connection and setup errors visible to the supervisor.
// Once a session starts, rebuild it after disconnect. Run sessions serially
// so an executing handler can settle on its original channel before reconnect.
func (b broker) run(ctx context.Context, logger *slog.Logger, setup func(*session) (func() error, error)) error {
	const initialDelay = 500 * time.Millisecond
	delay := initialDelay
	started := false
	for ctx.Err() == nil {
		s, err := b.connect(ctx)
		if err == nil {
			var serve func() error
			serve, err = setup(s)
			if err == nil {
				started = true
				delay = initialDelay
				err = serve()
			}
			s.conn.CloseDeadline(time.Now().Add(time.Second))
		}
		if ctx.Err() != nil {
			return nil
		}
		if !started {
			return err
		}

		wait := delay/2 + rand.N(delay/2)
		logger.Error("RabbitMQ session interrupted", "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
			delay = min(2*delay, 10*time.Second)
		}
	}
	return nil
}

func (b broker) connect(ctx context.Context) (*session, error) {
	conn, err := dial(ctx, b.url)
	if err != nil {
		return nil, fmt.Errorf("connect RabbitMQ: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.CloseDeadline(time.Now().Add(time.Second))
		return nil, fmt.Errorf("open RabbitMQ channel: %w", err)
	}
	queue, err := DeclareDispatchQueue(ch, b.exchange, b.queue, b.routingKey)
	if err != nil {
		conn.CloseDeadline(time.Now().Add(time.Second))
		return nil, fmt.Errorf("declare dispatch queue: %w", err)
	}
	return &session{conn: conn, ch: ch, queue: queue.Name}, nil
}

// Interrupt both TCP dialing and the AMQP handshake on shutdown. Once open,
// the session owns the socket through the end of any in-flight delivery.
func dial(ctx context.Context, url string) (*amqp091.Connection, error) {
	uri, err := amqp091.ParseURI(url)
	if err != nil {
		return nil, err
	}
	timeout := 30 * time.Second
	if uri.ConnectionTimeout != 0 {
		timeout = time.Duration(uri.ConnectionTimeout) * time.Millisecond
	}
	var stop func() bool
	var socket net.Conn
	conn, err := amqp091.DialConfig(url, amqp091.Config{
		Locale: "en_US",
		Dial: func(network, addr string) (net.Conn, error) {
			d := net.Dialer{Timeout: timeout}
			c, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			socket = c
			stop = context.AfterFunc(ctx, func() { c.Close() })
			return c, c.SetDeadline(time.Now().Add(timeout))
		},
	})
	if stop != nil {
		stop()
		if err != nil {
			socket.Close()
		}
	}
	return conn, err
}

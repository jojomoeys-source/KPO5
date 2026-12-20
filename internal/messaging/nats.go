package messaging

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/jojomoeys-source/KPO5/internal/storage"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func Run(ctx context.Context, address string, db *sql.DB, durable, subject string, handle func(context.Context, []byte) error) {
	for ctx.Err() == nil {
		err := run(ctx, address, db, durable, subject, handle)
		if ctx.Err() != nil {
			return
		}
		slog.Error("jetstream unavailable", "consumer", durable, "error", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
}

func run(ctx context.Context, address string, db *sql.DB, durable, subject string, handle func(context.Context, []byte) error) error {
	conn, err := nats.Connect(address, nats.Name(durable), nats.Timeout(2*time.Second), nats.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		return err
	}
	setup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stream, err := js.CreateOrUpdateStream(setup, jetstream.StreamConfig{
		Name:      "PAYMENTS",
		Subjects:  []string{PaymentRequested, PaymentCompleted},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
		Discard:   jetstream.DiscardNew,
	})
	if err != nil {
		return err
	}
	consumer, err := stream.CreateOrUpdateConsumer(setup, jetstream.ConsumerConfig{
		Durable:       durable,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       10 * time.Second,
		MaxDeliver:    -1,
	})
	if err != nil {
		return err
	}

	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		storage.Poll(workerCtx, durable+" outbox", func(ctx context.Context) (bool, error) {
			return publishNext(ctx, db, js)
		})
	}()
	defer func() {
		stop()
		<-done
	}()
	return receive(ctx, consumer, handle)
}

func publishNext(ctx context.Context, db *sql.DB, js jetstream.JetStream) (bool, error) {
	var id, subject string
	var payload []byte
	err := db.QueryRowContext(ctx, `SELECT id, subject, payload FROM outbox ORDER BY rowid LIMIT 1`).
		Scan(&id, &subject, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	publishCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := js.Publish(publishCtx, subject, payload, jetstream.WithMsgID(id)); err != nil {
		return false, err
	}
	// Удаляем запись только после подтверждения от JetStream.
	_, err = db.ExecContext(ctx, `DELETE FROM outbox WHERE id = ?`, id)
	return err == nil, err
}

func receive(ctx context.Context, consumer jetstream.Consumer, handle func(context.Context, []byte) error) error {
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			return err
		}
		for msg := range batch.Messages() {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := handleMessage(ctx, msg, handle); err != nil {
				return err
			}
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, jetstream.ErrNoMessages) {
			return err
		}
	}
	return ctx.Err()
}

func handleMessage(ctx context.Context, msg jetstream.Msg, handle func(context.Context, []byte) error) error {
	err := handle(ctx, msg.Data())
	switch {
	case err == nil:
		return msg.Ack()
	case errors.Is(err, ErrInvalidEvent):
		slog.Warn("discarding invalid event", "subject", msg.Subject())
		return msg.Term()
	default:
		slog.Error("event processing failed", "subject", msg.Subject(), "error", err)
		return msg.NakWithDelay(time.Second)
	}
}

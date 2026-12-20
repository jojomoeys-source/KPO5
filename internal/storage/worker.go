package storage

import (
	"context"
	"log/slog"
	"time"
)

func Poll(ctx context.Context, name string, work func(context.Context) (bool, error)) {
	for ctx.Err() == nil {
		didWork, err := work(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("worker failed", "worker", name, "error", err)
		}
		if didWork && err == nil {
			continue
		}

		delay := 100 * time.Millisecond
		if err != nil {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
}

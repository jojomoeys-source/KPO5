package messaging

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const (
	PaymentRequested = "market.payment.requested"
	PaymentCompleted = "market.payment.completed"

	AccountMissing    = "account_not_found"
	InsufficientFunds = "insufficient_funds"
)

var ErrInvalidEvent = errors.New("invalid event")

type Request struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

type Result struct {
	OrderID string `json:"order_id"`
	Reason  string `json:"reason,omitempty"`
}

func Enqueue(ctx context.Context, tx *sql.Tx, id, subject string, event any) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (id, subject, payload) VALUES (?, ?, ?)`, id, subject, payload)
	return err
}

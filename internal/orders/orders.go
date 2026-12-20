package orders

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/jojomoeys-source/KPO5/internal/httpapi"
	"github.com/jojomoeys-source/KPO5/internal/messaging"
	"github.com/jojomoeys-source/KPO5/internal/storage"
)

const Schema = `
CREATE TABLE IF NOT EXISTS orders (
	id TEXT PRIMARY KEY,
	user_id TEXT NOT NULL,
	amount INTEGER NOT NULL CHECK (amount > 0),
	description TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
	payment_error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS orders_user ON orders(user_id);
`

const (
	newOrder  = "NEW"
	finished  = "FINISHED"
	cancelled = "CANCELLED"
)

type Order struct {
	ID           string `json:"id"`
	UserID       string `json:"user_id"`
	Amount       int64  `json:"amount"`
	Description  string `json:"description"`
	Status       string `json:"status"`
	PaymentError string `json:"payment_error,omitempty"`
}

type Service struct {
	DB *sql.DB
}

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", httpapi.WithUser(s.create))
	mux.HandleFunc("GET /orders", httpapi.WithUser(s.list))
	mux.HandleFunc("GET /orders/{id}", httpapi.WithUser(s.get))
	return mux
}

func (s Service) create(w http.ResponseWriter, r *http.Request, user string) {
	var body struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !httpapi.ReadJSON(w, r, &body) {
		return
	}
	body.Description = strings.TrimSpace(body.Description)
	if body.Amount <= 0 || body.Description == "" || utf8.RuneCountInString(body.Description) > 500 {
		httpapi.Error(w, http.StatusBadRequest, "укажите положительную сумму в копейках и описание до 500 символов")
		return
	}
	order := Order{
		ID: rand.Text(), UserID: user, Amount: body.Amount, Description: body.Description, Status: newOrder,
	}
	ctx := r.Context()
	err := storage.InTransaction(ctx, s.DB, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO orders (id, user_id, amount, description, status)
			VALUES (?, ?, ?, ?, ?)`, order.ID, user, order.Amount, order.Description, order.Status)
		if err != nil {
			return err
		}
		event := messaging.Request{OrderID: order.ID, UserID: user, Amount: order.Amount}
		return messaging.Enqueue(ctx, tx, "request."+order.ID, messaging.PaymentRequested, event)
	})
	if err != nil {
		httpapi.InternalError(w, r, err)
		return
	}
	w.Header().Set("Location", "/orders/"+order.ID)
	httpapi.JSON(w, http.StatusCreated, order)
}

func (s Service) list(w http.ResponseWriter, r *http.Request, user string) {
	rows, err := s.DB.QueryContext(r.Context(), `SELECT id, user_id, amount, description, status, payment_error
		FROM orders WHERE user_id = ? ORDER BY rowid DESC`, user)
	if err != nil {
		httpapi.InternalError(w, r, err)
		return
	}
	defer rows.Close()

	orders := make([]Order, 0)
	for rows.Next() {
		var order Order
		if err := rows.Scan(&order.ID, &order.UserID, &order.Amount, &order.Description, &order.Status, &order.PaymentError); err != nil {
			httpapi.InternalError(w, r, err)
			return
		}
		orders = append(orders, order)
	}
	if err := rows.Err(); err != nil {
		httpapi.InternalError(w, r, err)
		return
	}
	httpapi.JSON(w, http.StatusOK, orders)
}

func (s Service) get(w http.ResponseWriter, r *http.Request, user string) {
	var order Order
	err := s.DB.QueryRowContext(r.Context(), `SELECT id, user_id, amount, description, status, payment_error
		FROM orders WHERE id = ? AND user_id = ?`, r.PathValue("id"), user).
		Scan(&order.ID, &order.UserID, &order.Amount, &order.Description, &order.Status, &order.PaymentError)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		httpapi.Error(w, http.StatusNotFound, "заказ не найден")
	case err != nil:
		httpapi.InternalError(w, r, err)
	default:
		httpapi.JSON(w, http.StatusOK, order)
	}
}

func (s Service) ApplyResult(ctx context.Context, payload []byte) error {
	var event messaging.Result
	if err := json.Unmarshal(payload, &event); err != nil || event.OrderID == "" {
		return messaging.ErrInvalidEvent
	}
	status := finished
	switch event.Reason {
	case "":
	case messaging.AccountMissing, messaging.InsufficientFunds:
		status = cancelled
	default:
		return messaging.ErrInvalidEvent
	}

	_, err := s.DB.ExecContext(ctx, `UPDATE orders SET status = ?, payment_error = ?
		WHERE id = ? AND status = 'NEW'`, status, event.Reason, event.OrderID)
	return err
}

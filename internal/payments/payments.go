package payments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"net/http"

	"github.com/jojomoeys-source/KPO5/internal/httpapi"
	"github.com/jojomoeys-source/KPO5/internal/messaging"
	"github.com/jojomoeys-source/KPO5/internal/storage"
)

const Schema = `
CREATE TABLE IF NOT EXISTS accounts (
	user_id TEXT PRIMARY KEY,
	balance INTEGER NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE IF NOT EXISTS inbox (
	order_id TEXT PRIMARY KEY,
	user_id TEXT NOT NULL,
	amount INTEGER NOT NULL CHECK (amount > 0),
	processed INTEGER NOT NULL DEFAULT 0 CHECK (processed IN (0, 1))
);
CREATE INDEX IF NOT EXISTS inbox_pending ON inbox(processed);
`

type account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

type Service struct {
	DB *sql.DB
}

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /account", httpapi.WithUser(s.create))
	mux.HandleFunc("GET /account", httpapi.WithUser(s.get))
	mux.HandleFunc("POST /account/top-up", httpapi.WithUser(s.topUp))
	return mux
}

func (s Service) create(w http.ResponseWriter, r *http.Request, user string) {
	var balance int64
	err := s.DB.QueryRowContext(r.Context(), `INSERT INTO accounts (user_id) VALUES (?)
		ON CONFLICT(user_id) DO NOTHING RETURNING balance`, user).Scan(&balance)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		httpapi.Error(w, http.StatusConflict, "счёт уже существует")
	case err != nil:
		httpapi.InternalError(w, r, err)
	default:
		httpapi.JSON(w, http.StatusCreated, account{UserID: user, Balance: balance})
	}
}

func (s Service) get(w http.ResponseWriter, r *http.Request, user string) {
	var balance int64
	err := s.DB.QueryRowContext(r.Context(), `SELECT balance FROM accounts WHERE user_id = ?`, user).Scan(&balance)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		httpapi.Error(w, http.StatusNotFound, "счёт не найден")
	case err != nil:
		httpapi.InternalError(w, r, err)
	default:
		httpapi.JSON(w, http.StatusOK, account{UserID: user, Balance: balance})
	}
}

var (
	errAccountMissing  = errors.New("account missing")
	errBalanceOverflow = errors.New("balance overflow")
)

func (s Service) topUp(w http.ResponseWriter, r *http.Request, user string) {
	var body struct {
		Amount int64 `json:"amount"`
	}
	if !httpapi.ReadJSON(w, r, &body) {
		return
	}
	if body.Amount <= 0 {
		httpapi.Error(w, http.StatusBadRequest, "укажите положительную сумму в копейках")
		return
	}

	ctx := r.Context()
	var balance int64
	err := storage.InTransaction(ctx, s.DB, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `UPDATE accounts SET balance = balance + ?
			WHERE user_id = ? AND balance <= ? RETURNING balance`, body.Amount, user, math.MaxInt64-body.Amount).Scan(&balance)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		exists, err := accountExists(ctx, tx, user)
		if err != nil {
			return err
		}
		if exists {
			return errBalanceOverflow
		}
		return errAccountMissing
	})
	switch {
	case errors.Is(err, errAccountMissing):
		httpapi.Error(w, http.StatusNotFound, "счёт не найден")
	case errors.Is(err, errBalanceOverflow):
		httpapi.Error(w, http.StatusConflict, "превышен допустимый баланс")
	case err != nil:
		httpapi.InternalError(w, r, err)
	default:
		httpapi.JSON(w, http.StatusOK, account{UserID: user, Balance: balance})
	}
}

func (s Service) ReceiveRequest(ctx context.Context, payload []byte) error {
	var event messaging.Request
	if err := json.Unmarshal(payload, &event); err != nil || event.OrderID == "" || event.UserID == "" || event.Amount <= 0 {
		return messaging.ErrInvalidEvent
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO inbox (order_id, user_id, amount) VALUES (?, ?, ?)
		ON CONFLICT(order_id) DO NOTHING`, event.OrderID, event.UserID, event.Amount)
	return err
}

func (s Service) ProcessNext(ctx context.Context) (bool, error) {
	var request messaging.Request
	err := storage.InTransaction(ctx, s.DB, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `SELECT order_id, user_id, amount FROM inbox
			WHERE processed = 0 ORDER BY rowid LIMIT 1`).Scan(&request.OrderID, &request.UserID, &request.Amount)
		if err != nil {
			return err
		}
		result, err := pay(ctx, tx, request)
		if err != nil {
			return err
		}
		if err := messaging.Enqueue(ctx, tx, "result."+request.OrderID, messaging.PaymentCompleted, result); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE inbox SET processed = 1 WHERE order_id = ?`, request.OrderID)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func pay(ctx context.Context, tx *sql.Tx, request messaging.Request) (messaging.Result, error) {
	result := messaging.Result{OrderID: request.OrderID}
	update, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - ?
		WHERE user_id = ? AND balance >= ?`, request.Amount, request.UserID, request.Amount)
	if err != nil {
		return result, err
	}
	n, err := update.RowsAffected()
	if err != nil || n == 1 {
		return result, err
	}
	exists, err := accountExists(ctx, tx, request.UserID)
	if err != nil {
		return result, err
	}
	result.Reason = messaging.AccountMissing
	if exists {
		result.Reason = messaging.InsufficientFunds
	}
	return result, nil
}

func accountExists(ctx context.Context, tx *sql.Tx, user string) (bool, error) {
	var exists bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM accounts WHERE user_id = ?)`, user).Scan(&exists)
	return exists, err
}

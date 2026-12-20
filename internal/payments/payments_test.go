package payments

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/jojomoeys-source/KPO5/internal/storage"
)

const paymentEvent = `{"order_id":"order-1","user_id":"student","amount":30}`

func TestDuplicateAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "payments.db")
	service := openPayments(t, path)
	seedAccount(t, service)

	for range 2 {
		if err := service.ReceiveRequest(ctx, []byte(paymentEvent)); err != nil {
			t.Fatal(err)
		}
	}
	// Доставка уже подтверждена, но обработчик inbox ещё не списал деньги.
	if err := service.DB.Close(); err != nil {
		t.Fatal(err)
	}
	service = openPayments(t, path)
	if done, err := service.ProcessNext(ctx); err != nil || !done {
		t.Fatalf("process persisted payment: done=%t, err=%v", done, err)
	}

	if _, err := service.DB.Exec(`DELETE FROM outbox`); err != nil {
		t.Fatal(err)
	}
	if err := service.ReceiveRequest(ctx, []byte(paymentEvent)); err != nil {
		t.Fatal(err)
	}
	if done, err := service.ProcessNext(ctx); err != nil || done {
		t.Fatalf("reprocess payment: done=%t, err=%v", done, err)
	}
	checkBalance(t, service, 70)
}

func TestOutboxFailureRollsBackPayment(t *testing.T) {
	ctx := context.Background()
	service := openPayments(t, filepath.Join(t.TempDir(), "payments.db"))
	seedAccount(t, service)
	if err := service.ReceiveRequest(ctx, []byte(paymentEvent)); err != nil {
		t.Fatal(err)
	}
	_, err := service.DB.Exec(`CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox
		BEGIN SELECT RAISE(ABORT, 'outbox unavailable'); END`)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := service.ProcessNext(ctx); err == nil || done {
		t.Fatalf("expected outbox failure: done=%t, err=%v", done, err)
	}
	checkBalance(t, service, 100)

	if _, err := service.DB.Exec(`DROP TRIGGER fail_outbox`); err != nil {
		t.Fatal(err)
	}
	if done, err := service.ProcessNext(ctx); err != nil || !done {
		t.Fatalf("retry payment: done=%t, err=%v", done, err)
	}
	checkBalance(t, service, 70)

	var results int
	if err := service.DB.QueryRow(`SELECT count(*) FROM outbox WHERE id = 'result.order-1'`).Scan(&results); err != nil {
		t.Fatal(err)
	}
	if results != 1 {
		t.Fatalf("got %d results, want 1", results)
	}
}

func openPayments(t *testing.T, path string) Service {
	t.Helper()
	db, err := storage.Open(path, Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return Service{DB: db}
}

func seedAccount(t *testing.T, service Service) {
	t.Helper()
	if _, err := service.DB.Exec(`INSERT INTO accounts (user_id, balance) VALUES ('student', 100)`); err != nil {
		t.Fatal(err)
	}
}

func checkBalance(t *testing.T, service Service, want int64) {
	t.Helper()
	var got int64
	if err := service.DB.QueryRow(`SELECT balance FROM accounts WHERE user_id = 'student'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("balance = %d, want %d", got, want)
	}
}

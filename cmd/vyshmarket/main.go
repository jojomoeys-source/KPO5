package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jojomoeys-source/KPO5/internal/httpapi"
	"github.com/jojomoeys-source/KPO5/internal/messaging"
	"github.com/jojomoeys-source/KPO5/internal/orders"
	"github.com/jojomoeys-source/KPO5/internal/payments"
	"github.com/jojomoeys-source/KPO5/internal/storage"
)

func main() {
	if len(os.Args) != 2 {
		slog.Error("usage: vyshmarket gateway|orders|payments")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1]); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role string) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	var db *sql.DB
	defer func() {
		cancel()
		workers.Wait()
		if db != nil {
			db.Close()
		}
	}()

	var address string
	var handler http.Handler
	var err error
	broker := env("NATS_URL", "nats://127.0.0.1:4222")
	switch role {
	case "gateway":
		router, err := gateway()
		if err != nil {
			return err
		}
		address, handler = ":8080", router
	case "orders":
		db, err = storage.Open(env("DB_PATH", "data/orders.db"), orders.Schema)
		if err != nil {
			return err
		}
		service := orders.Service{DB: db}
		address, handler = ":8081", service.Handler()
		workers.Add(1)
		go func() {
			defer workers.Done()
			messaging.Run(ctx, broker, db, "orders", messaging.PaymentCompleted, service.ApplyResult)
		}()
	case "payments":
		db, err = storage.Open(env("DB_PATH", "data/payments.db"), payments.Schema)
		if err != nil {
			return err
		}
		service := payments.Service{DB: db}
		address, handler = ":8082", service.Handler()
		workers.Add(2)
		go func() {
			defer workers.Done()
			messaging.Run(ctx, broker, db, "payments", messaging.PaymentRequested, service.ReceiveRequest)
		}()
		go func() {
			defer workers.Done()
			storage.Poll(ctx, "payments inbox", service.ProcessNext)
		}()
	default:
		return fmt.Errorf("unknown service %q", role)
	}

	server := &http.Server{
		Addr:              env("HTTP_ADDR", address),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errs := make(chan error, 1)
	go func() {
		slog.Info("listening", "service", role, "address", server.Addr)
		errs <- server.ListenAndServe()
	}()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if err := server.Shutdown(shutdown); err != nil {
			server.Close()
			return err
		}
		return nil
	}
}

func gateway() (http.Handler, error) {
	orders, err := proxy(env("ORDERS_URL", "http://127.0.0.1:8081"))
	if err != nil {
		return nil, err
	}
	payments, err := proxy(env("PAYMENTS_URL", "http://127.0.0.1:8082"))
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/orders", orders)
	mux.Handle("/orders/", orders)
	mux.Handle("/account", payments)
	mux.Handle("/account/", payments)
	return mux, nil
}

func proxy(address string) (*httputil.ReverseProxy, error) {
	target, err := url.Parse(address)
	if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return nil, errors.New("invalid upstream URL: " + address)
	}
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			slog.Error("upstream unavailable", "host", target.Host, "error", err)
			httpapi.Error(w, http.StatusBadGateway, "сервис недоступен")
		},
	}, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

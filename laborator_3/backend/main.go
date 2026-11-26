//go:build ignore

// Build this file explicitly from laborator_2 to use its vendored dependencies.
package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/DymaMcl/PAD_labs_2026/laborator_2/accounts"
)

type faults struct {
	LatencyMS int     `json:"latency_ms"`
	ErrorRate float64 `json:"error_rate"`
	Down      bool    `json:"down"`
}

func main() {
	addr := os.Getenv("BACKEND_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8091"
	}
	store, err := accounts.Open(os.Getenv("ACCOUNTS_JOURNAL"), accounts.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()
	if os.Getenv("ACCOUNTS_JOURNAL") == "" {
		_, _, err = store.Credit(context.Background(), accounts.CreditCmd{
			Account: "ACC-1", Amount: 1000, Currency: accounts.Currency, Key: "lab3-seed",
		})
		if err != nil {
			log.Fatal(err)
		}
	}

	var current atomic.Pointer[faults]
	initial := faults{Down: os.Getenv("BACKEND_DOWN") == "true"}
	if value := os.Getenv("BACKEND_LATENCY_MS"); value != "" {
		initial.LatencyMS, err = strconv.Atoi(value)
		if err != nil {
			log.Fatal(err)
		}
	}
	if value := os.Getenv("BACKEND_ERROR_RATE"); value != "" {
		initial.ErrorRate, err = strconv.ParseFloat(value, 64)
		if err != nil {
			log.Fatal(err)
		}
	}
	if !initial.valid() {
		log.Fatal("invalid backend faults")
	}
	current.Store(&initial)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		// Slow application calls do not make the liveness probe slow.
		if current.Load().Down {
			http.Error(w, "backend down", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /admin/faults", func(w http.ResponseWriter, r *http.Request) {
		var next faults
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&next) != nil || !next.valid() {
			http.Error(w, "invalid faults", http.StatusBadRequest)
			return
		}
		current.Store(&next)
		log.Printf("faults %+v", next)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /accounts/{id}", func(w http.ResponseWriter, r *http.Request) {
		fault := current.Load()
		if fault.Down {
			http.Error(w, "backend down", http.StatusServiceUnavailable)
			return
		}
		timer := time.NewTimer(time.Duration(fault.LatencyMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
		if rand.Float64() < fault.ErrorRate {
			http.Error(w, "injected error", http.StatusInternalServerError)
			return
		}
		id := r.PathValue("id")
		balance, version := store.Balance(id)
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"account_id": id, "balance_minor": balance, "version": version,
		}); err != nil {
			log.Printf("response: %v", err)
		}
	})
	log.Printf("accounts backend %s", addr)
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.ListenAndServe())
}

func (f faults) valid() bool {
	return f.LatencyMS >= 0 && f.LatencyMS <= 60000 && f.ErrorRate >= 0 && f.ErrorRate <= 1
}

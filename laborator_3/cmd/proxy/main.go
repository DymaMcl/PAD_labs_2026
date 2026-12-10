package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/DymaMcl/PAD_labs_2026/laborator_3/proxy"
)

func main() {
	cfg, err := proxy.FromEnv()
	if err != nil {
		log.Fatal(err)
	}
	addresses := os.Getenv("BACKENDS")
	if addresses == "" {
		addresses = "http://127.0.0.1:8091,http://127.0.0.1:8092,http://127.0.0.1:8093"
	}
	addr := os.Getenv("PROXY_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	p, err := proxy.New(cfg, strings.Split(addresses, ","))
	if err != nil {
		log.Fatal(err)
	}
	p.StartHealthChecks(context.Background())
	server := &http.Server{Addr: addr, Handler: p.Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Printf("reverse proxy %s", addr)
	log.Fatal(server.ListenAndServe())
}

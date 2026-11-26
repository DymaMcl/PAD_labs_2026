package proxy

import (
	"bytes"
	"context"
	_ "embed"
	"io"
	"net/http"
	"strconv"
)

//go:embed web/index.html
var dashboard []byte

func serveDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(dashboard)
}

func (p *Proxy) setBackendFaults(w http.ResponseWriter, r *http.Request) {
	index, err := strconv.Atoi(r.PathValue("index"))
	if err != nil || index < 0 || index >= len(p.backends) {
		http.NotFound(w, r)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), p.cfg.Total)
	defer cancel()
	body := http.MaxBytesReader(w, r.Body, 1024)
	payload, err := io.ReadAll(body)
	if err != nil {
		http.Error(w, "invalid faults payload", http.StatusBadRequest)
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, p.backends[index].url+"/admin/faults", bytes.NewReader(payload))
	if err != nil {
		http.Error(w, "invalid backend", http.StatusBadGateway)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := p.client.Do(req)
	if err != nil {
		http.Error(w, "backend administration unavailable", http.StatusBadGateway)
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		http.Error(w, http.StatusText(response.StatusCode), response.StatusCode)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type process struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func start(binary string, env []string, output io.Writer) (*process, error) {
	p := &process{cmd: exec.Command(binary), done: make(chan struct{})}
	p.cmd.Env = append(os.Environ(), env...)
	p.cmd.Stdout, p.cmd.Stderr = output, output
	if err := p.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	return p, nil
}

func (p *process) stop() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

func waitReady(ctx context.Context, p *process, target string, acceptsDown bool) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	client := &http.Client{Timeout: 200 * time.Millisecond}
	for {
		req, _ := http.NewRequestWithContext(ctx, "GET", target, nil)
		response, err := client.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode < 300 || (acceptsDown && response.StatusCode == http.StatusServiceUnavailable) {
				return nil
			}
		}
		select {
		case <-p.done:
			return fmt.Errorf("child exited: %v", p.err)
		case <-ctx.Done():
			return fmt.Errorf("readiness %s: %w", target, ctx.Err())
		case <-ticker.C:
		}
	}
}

type topology struct {
	proxy    *process
	backends []*process
	urls     []string
	public   string
}

func launch(ctx context.Context, bin string, port int, proxyEnv, backendEnv []string, output io.Writer) (_ *topology, err error) {
	t := &topology{}
	defer func() {
		if err != nil {
			t.stop()
		}
	}()
	for i := 1; i <= 3; i++ {
		addr := "127.0.0.1:" + strconv.Itoa(port+i)
		env := append(append([]string{}, backendEnv...), "BACKEND_ADDR="+addr)
		p, err := start(filepath.Join(bin, "backend.exe"), env, output)
		if err != nil {
			return nil, err
		}
		t.backends = append(t.backends, p)
		t.urls = append(t.urls, "http://"+addr)
		if err := waitReady(ctx, p, "http://"+addr+"/health", true); err != nil {
			return nil, err
		}
	}
	addr := "127.0.0.1:" + strconv.Itoa(port)
	t.public = "http://" + addr
	env := append(append([]string{}, proxyEnv...), "BACKENDS="+strings.Join(t.urls, ","), "PROXY_ADDR="+addr)
	t.proxy, err = start(filepath.Join(bin, "proxy.exe"), env, output)
	if err != nil {
		return nil, err
	}
	if err := waitReady(ctx, t.proxy, t.public+"/stats", false); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *topology) stop() {
	if t.proxy != nil {
		t.proxy.stop()
	}
	for _, p := range t.backends {
		p.stop()
	}
}

func build(ctx context.Context, bin string) error {
	for _, target := range []struct{ dir, pkg, name string }{
		{".", "./cmd/proxy", "proxy.exe"},
		{"../laborator_2", "../laborator_3/backend/main.go", "backend.exe"},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(bin, target.name), target.pkg)
		cmd.Dir = target.dir
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("build %s: %w", target.pkg, err)
		}
	}
	return nil
}

func run() error {
	bench := flag.Bool("bench", false, "ruleaza cele cinci scenarii")
	port := flag.Int("port", 8090, "portul proxy-ului; cele trei replici folosesc porturile urmatoare")
	rate := flag.Int("rate", 400, "cereri pe secunda in benchmark")
	duration := flag.Duration("duration", 4*time.Second, "durata masurata dupa injectarea defectului")
	output := flag.String("out", "results/measurements.json", "rezultate brute")
	flag.Parse()
	if *port < 1024 || *port > 65532 || *rate < 20 || *rate > 5000 ||
		*duration < time.Second || *duration > time.Minute {
		return fmt.Errorf("invalid flags")
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	bin, err := os.MkdirTemp("", "pad-lab3-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(bin)
	if err := build(ctx, bin); err != nil {
		return err
	}
	if *bench {
		return benchmark(ctx, bin, *port, *rate, *duration, *output)
	}

	t, err := launch(ctx, bin, *port, nil, nil, os.Stderr)
	if err != nil {
		return err
	}
	defer t.stop()
	log.Printf("proxy %s; Ctrl+C pentru oprire", t.public)
	select {
	case <-ctx.Done():
		return nil
	case <-t.proxy.done:
		return fmt.Errorf("proxy exited: %v", t.proxy.err)
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

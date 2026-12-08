package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("lateness-gate: %v", err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("lateness-gate", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:8488", "HTTP listen address for ingestion requests")
	metricsListen := fs.String("metrics-listen", "", "optional separate private HTTP listen address for /health and /metrics")
	upstream := fs.String("upstream", "", "private vminsert base URL (e.g. http://127.0.0.1:8480)")
	tenantsCSV := fs.String("tenants", "", "comma-separated allowlist of tenants (e.g. 1:2,7:9)")
	maxIngressAge := fs.Duration("max-ingress-age", 0, "maximum allowed sample age at admission (must stay below L minus flush/skew/forward margins)")
	maxFutureSkew := fs.Duration("max-future-skew", DefaultMaxFutureSkew, "maximum allowed future sample timestamp skew (0 disables)")
	forwardTimeout := fs.Duration("forward-timeout", DefaultForwardTimeout, "synchronous upstream forward timeout (zero retries)")
	maxRequestBytes := fs.Int("max-request-bytes", DefaultMaxRequestBytes, "maximum compressed and decompressed request size in bytes")
	maxConcurrent := fs.Int("max-concurrent-requests", DefaultMaxConcurrentRequests, "maximum concurrent in-flight ingestion requests")
	readTimeout := fs.Duration("read-timeout", 10*time.Second, "HTTP server read timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	var tenants []string
	for _, raw := range strings.Split(*tenantsCSV, ",") {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			tenants = append(tenants, trimmed)
		}
	}
	gate, err := New(Config{
		Upstream:              *upstream,
		Tenants:               tenants,
		MaxIngressAge:         *maxIngressAge,
		MaxFutureSkew:         *maxFutureSkew,
		ForwardTimeout:        *forwardTimeout,
		MaxRequestBytes:       *maxRequestBytes,
		MaxConcurrentRequests: *maxConcurrent,
		ExposeMetricsOnWrite:  *metricsListen == "",
	})
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *listen, err)
	}
	// WriteTimeout covers header read + body read + synchronous upstream forward.
	server := &http.Server{
		Handler:           gate,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       *readTimeout,
		WriteTimeout:      *readTimeout + *forwardTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
	}
	var adminServer *http.Server
	var adminListener net.Listener
	if *metricsListen != "" {
		adminListener, err = (&net.ListenConfig{}).Listen(context.Background(), "tcp", *metricsListen)
		if err != nil {
			_ = listener.Close()
			return fmt.Errorf("listen metrics %s: %w", *metricsListen, err)
		}
		adminServer = &http.Server{
			Handler:           gate.AdminHandler(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       5 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
	}
	log.Printf("lateness-gate listening on %s metrics=%q upstream=%s tenants=%v max_ingress_age=%s forward_timeout=%s max_future_skew=%s max_concurrent=%d",
		listener.Addr(), *metricsListen, gate.upstream, gate.AllowedTenants(), gate.maxIngressAge, gate.forwardTimeout, gate.maxFutureSkew, cap(gate.sem))

	return serveUntilSignal(server, listener, adminServer, adminListener)
}

func serveUntilSignal(server *http.Server, listener net.Listener, adminServer *http.Server, adminListener net.Listener) error {
	errCh := make(chan error, 2)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	if adminServer != nil {
		go func() {
			if err := adminServer.Serve(adminListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	var serveErr error
	select {
	case serveErr = <-errCh:
	case sig := <-sigCh:
		log.Printf("lateness-gate shutting down on %s", sig)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(ctx)
	if adminServer != nil {
		shutdownErr = errors.Join(shutdownErr, adminServer.Shutdown(ctx))
	}
	if serveErr != nil {
		return serveErr
	}
	return shutdownErr
}

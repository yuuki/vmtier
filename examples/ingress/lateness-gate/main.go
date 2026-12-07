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
	listen := fs.String("listen", "127.0.0.1:8488", "HTTP listen address")
	upstream := fs.String("upstream", "", "private vminsert base URL (e.g. http://127.0.0.1:8480)")
	tenantsCSV := fs.String("tenants", "", "comma-separated allowlist of tenants (e.g. 1:2,7:9)")
	maxIngressAge := fs.Duration("max-ingress-age", 0, "maximum allowed sample age at admission (must stay below L minus flush/skew/forward margins)")
	maxFutureSkew := fs.Duration("max-future-skew", DefaultMaxFutureSkew, "maximum allowed future sample timestamp skew (0 disables)")
	forwardTimeout := fs.Duration("forward-timeout", DefaultForwardTimeout, "synchronous upstream forward timeout (zero retries)")
	maxRequestBytes := fs.Int("max-request-bytes", DefaultMaxRequestBytes, "maximum compressed and decompressed request size in bytes")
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
		Upstream:        *upstream,
		Tenants:         tenants,
		MaxIngressAge:   *maxIngressAge,
		MaxFutureSkew:   *maxFutureSkew,
		ForwardTimeout:  *forwardTimeout,
		MaxRequestBytes: *maxRequestBytes,
	})
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *listen, err)
	}
	server := &http.Server{
		Handler:           gate,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       *readTimeout,
		WriteTimeout:      *forwardTimeout + 5*time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("lateness-gate listening on %s upstream=%s tenants=%v max_ingress_age=%s forward_timeout=%s max_future_skew=%s",
		listener.Addr(), gate.upstream, gate.AllowedTenants(), gate.maxIngressAge, gate.forwardTimeout, gate.maxFutureSkew)

	errCh := make(chan error, 1)
	go func() {
		if serveErr := server.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case serveErr := <-errCh:
		return serveErr
	case sig := <-sigCh:
		log.Printf("lateness-gate shutting down on %s", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			return err
		}
		return <-errCh
	}
}

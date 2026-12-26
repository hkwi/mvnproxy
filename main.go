package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("maven proxy stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	file := flag.String("config", "", "server JSON configuration (uses config.json if present and -origins is unset)")
	hosts := flag.String("origins", "", "JSON configuration keyed by origin hostname")
	check := flag.Bool("check-config", false, "validate configuration and exit")
	flag.Parse()
	c, err := loadConfig(*file, *hosts)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p, err := newProxy(ctx, c, log)
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	if *check {
		return nil
	}
	if err := p.openStorage(); err != nil {
		return err
	}
	defer func() {
		cancel()
		wait, done := context.WithTimeout(context.Background(), 2*time.Second)
		defer done()
		p.awaitWorkers(wait)
		p.closeIdleConnections()
	}()
	server := &http.Server{
		Addr: c.Listen, Handler: p, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: time.Duration(c.FetchTimeout) + 30*time.Second,
		IdleTimeout: time.Minute, MaxHeaderBytes: 32 << 10,
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	log.Info("maven cache proxy started", "listen", c.Listen, "repositories", len(p.instances))

	select {
	case err := <-errs:
		return err
	case <-signals.Done():
		wait, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		err := server.Shutdown(wait)
		if errors.Is(err, context.DeadlineExceeded) {
			cancel()
			_ = server.Close()
			log.Warn("shutdown deadline reached; canceled active work")
			return nil
		}
		return err
	}
}

func loadConfig(server, hosts string) (config, error) {
	c := defaultConfig()
	implicitServer := server == "" && hosts == ""
	if implicitServer {
		server = "config.json"
	}
	if server != "" {
		f, err := os.Open(server)
		switch {
		case err == nil:
			c.serverConfig, err = decodeConfig(f)
			f.Close()
			if err != nil {
				return c, err
			}
		case !implicitServer || !errors.Is(err, os.ErrNotExist):
			return c, err
		}
	}
	var registered map[string]*hostConfig
	if hosts != "" {
		f, err := os.Open(hosts)
		if err != nil {
			return c, err
		}
		registered, err = readHosts(f)
		f.Close()
		if err != nil {
			return c, err
		}
	}
	c.hosts = withBuiltinHosts(registered)
	return c, nil
}

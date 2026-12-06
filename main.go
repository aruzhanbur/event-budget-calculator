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
	"syscall"
	"time"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *address); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()

	service := NewTaskService()
	if err := service.Start(2, 3); err != nil {
		return err
	}
	server := &http.Server{
		Handler:           newTaskHandler(service),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      8 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	log.Printf("Budget API listening on http://%s", listener.Addr())
	return serve(ctx, listener, server, service)
}

func serve(ctx context.Context, listener net.Listener, server *http.Server, service *TaskService) error {
	serverResult := make(chan error, 1)
	go func() {
		serverResult <- server.Serve(listener)
	}()

	var serveErr error
	serveReturned := false
	select {
	case <-ctx.Done():
	case serveErr = <-serverResult:
		serveReturned = true
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := shutdownApplication(shutdownCtx, server, service)
	if !serveReturned {
		serveErr = <-serverResult
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, shutdownErr)
}

func shutdownApplication(ctx context.Context, server *http.Server, service *TaskService) error {
	service.BeginShutdown()
	httpErr := server.Shutdown(ctx)
	if httpErr != nil {
		_ = server.Close()
		httpErr = fmt.Errorf("HTTP shutdown: %w", httpErr)
	}
	poolErr := service.ShutdownContext(ctx)
	if poolErr != nil {
		poolErr = fmt.Errorf("worker pool shutdown: %w", poolErr)
	}
	return errors.Join(httpErr, poolErr)
}

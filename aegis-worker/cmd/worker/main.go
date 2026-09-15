package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/omgond7/AEGIS/aegis-worker/internal/config"
	"github.com/omgond7/AEGIS/aegis-worker/internal/worker"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	var logLevel slog.Level
	switch cfg.LogLevel {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	slog.SetDefault(logger)

	logger.Info("starting AEGIS worker", "name", cfg.WorkerName, "server", cfg.ServerURL, "concurrency", cfg.MaxConcurrency)

	w := worker.NewWorker(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle OS signals for graceful shutdown
	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGTERM, syscall.SIGINT)
		sig := <-quit
		logger.Info("received shutdown signal", "signal", sig.String())
		cancel()
	}()

	if err := w.Start(ctx); err != nil {
		logger.Error("worker failed to start", "error", err)
		os.Exit(1)
	}

	// Wait for context cancellation (triggered by signal handler)
	<-ctx.Done()

	// Graceful shutdown with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()

	if err := w.Shutdown(shutdownCtx); err != nil {
		logger.Error("error during worker shutdown", "error", err)
		os.Exit(1)
	}

	logger.Info("worker stopped successfully")
}

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"stack-atlas-engine/internal/app"
	"stack-atlas-engine/internal/platform/config"
	"stack-atlas-engine/internal/platform/logging"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/gosandbox"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		_, _ = os.Stderr.WriteString(fmt.Sprintf("worker configuration: %v\n", err))
		os.Exit(2)
	}

	logger := logging.New(cfg.LogLevel, os.Stdout)
	metrics := observability.NewMetrics()
	sandbox := gosandbox.New(
		gosandbox.WithAllowHostProcessFallback(cfg.SandboxAllowHostFallback),
		gosandbox.WithStdlibCacheDir(cfg.SandboxStdlibCacheDir),
		gosandbox.WithMetrics(metrics),
		gosandbox.WithLogger(logger),
	)

	worker, err := app.NewConfiguredWorker(
		logger,
		cfg,
		sandbox,
		app.WithMetrics(metrics),
		app.WithCloseHook(sandbox.Close),
	)
	if err != nil {
		_ = sandbox.Close()
		_, _ = os.Stderr.WriteString(fmt.Sprintf("worker composition: %v\n", err))
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	worker.Run(ctx)
}

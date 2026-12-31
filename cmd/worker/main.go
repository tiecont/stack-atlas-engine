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
	"stack-atlas-engine/internal/runner/registry"
)

// version is stamped at build time via -ldflags "-X main.version=1.0.0".
var version = "dev"

func main() {
	cfg, err := config.Load()
	if err != nil {
		_, _ = os.Stderr.WriteString(fmt.Sprintf("worker configuration: %v\n", err))
		os.Exit(2)
	}

	logger := logging.New(cfg.LogLevel, os.Stdout)
	metrics := observability.NewMetrics()
	runnerRegistry := registry.NewDefault(registry.DefaultConfig{
		AllowHostProcessFallback: cfg.SandboxAllowHostFallback,
		StdlibCacheDir:           cfg.SandboxStdlibCacheDir,
		CgroupRoot:               cfg.SandboxCgroupRoot,
		Metrics:                  metrics,
		Logger:                   logger,
	})

	logger.Info(
		"worker initialized",
		"version", version,
		"runtimes", runnerRegistry.Runtimes(),
		"max_concurrent_jobs", cfg.MaxConcurrentJobs,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runnerRegistry.StartWarmup(ctx)

	worker, err := app.NewConfiguredWorker(
		logger,
		cfg,
		runnerRegistry,
		app.WithMetrics(metrics),
		app.WithCloseHook(runnerRegistry.Close),
	)
	if err != nil {
		_ = runnerRegistry.Close()
		_, _ = os.Stderr.WriteString(fmt.Sprintf("worker composition: %v\n", err))
		os.Exit(2)
	}

	if err := worker.Run(ctx); err != nil {
		logger.Error("worker exited with fatal error", "error", err)
		os.Exit(1)
	}
}

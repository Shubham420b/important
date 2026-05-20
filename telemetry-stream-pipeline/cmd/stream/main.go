// Command stream runs the Shasta Cloud telemetry stream service. It
// loads config, builds the App, runs the worker pool, and shuts down
// gracefully on SIGINT/SIGTERM.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/app"
	"github.com/shasta-cloud/telemetry-stream-pipeline/internal/config"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	rootCtx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	cfg, err := config.Load(rootCtx)
	if err != nil {
		return err
	}

	a, err := app.Build(rootCtx, cfg, app.BuildOptions{})
	if err != nil {
		return err
	}

	runErr := a.Run(rootCtx)

	// Always run shutdown, even if Run returned an error (Run only
	// returns when ctx is canceled or a fatal pool error happens).
	shutdownCtx, scancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer scancel()
	sErr := a.Shutdown(shutdownCtx)

	switch {
	case errors.Is(runErr, context.Canceled), runErr == nil:
		return sErr
	default:
		// Combine if both surfaced.
		if sErr != nil {
			return errors.Join(runErr, sErr)
		}
		return runErr
	}
}

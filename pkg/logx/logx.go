// Package logx configures structured JSON logging (log/slog).
package logx

import (
	"log/slog"
	"os"
)

// Setup installs a JSON logger that tags every line with the service name.
func Setup(service string) {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	slog.SetDefault(slog.New(h).With("svc", service))
}

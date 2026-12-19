// Package logx sets up JSON logs.
package logx

import (
	"log/slog"
	"os"
)

func Setup(service string) {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	slog.SetDefault(slog.New(h).With("svc", service))
}

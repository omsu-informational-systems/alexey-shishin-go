package main

import (
	"log/slog"
	"os"
)

func fatal(logger *slog.Logger, message string, err error) {
	logger.Error(message, "error", err.Error())
	os.Exit(1)
}

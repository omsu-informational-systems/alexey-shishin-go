package main

import "log/slog"

type fatalExit struct{}

func fatal(logger *slog.Logger, message string, err error) {
	logger.Error(message, "error", err.Error())
	panic(fatalExit{})
}

package main

import (
	"log/slog"
	"os"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/lifecycle"
)

const shutdownTimeout = 10 * time.Second

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	wired := wire(logger)
	defer wired.stop()

	lifecycle.Serve(&lifecycle.Options{
		Server:          wired.server,
		ServeErr:        wired.serveErr,
		Ctx:             wired.ctx,
		Stop:            wired.stop,
		ServiceDone:     wired.serviceDone,
		ShutdownTimeout: wired.shutdownTimeout,
		Readers:         wired.readers,
		Producer:        wired.producer,
		Persistence:     wired.persistence,
		Logger:          logger,
		Fatal:           func(message string, err error) { fatal(logger, message, err) },
	})

	os.Exit(0)
}

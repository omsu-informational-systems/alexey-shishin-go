package main

import (
	"log/slog"
	"os"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/lifecycle"
)

const shutdownTimeout = 10 * time.Second

const exitFailure = 1

func main() {
	os.Exit(run())
}

func run() int {
	failed := false

	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				if _, ok := recovered.(fatalExit); !ok {
					panic(recovered)
				}

				failed = true
			}
		}()

		serve()
	}()

	if failed {
		return exitFailure
	}

	return 0
}

func serve() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	wired := wire(logger)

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

	wired.stop()
}

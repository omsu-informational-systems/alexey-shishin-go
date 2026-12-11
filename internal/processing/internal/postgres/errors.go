package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

const (
	uniqueViolationCode  = "23505"
	candlesPrimaryKey    = "candles_pkey"
	connectionClass      = "08"
	operatorClass        = "57"
	insufficientResClass = "53"
	sqlStateClassLength  = 2
)

func classifyError(operation string, err error) error {
	if err == nil {
		return nil
	}

	if isDuplicateCandle(err) {
		return fmt.Errorf("postgres: %s: %w", operation, ledger.ErrAlreadyRecorded)
	}

	if isUnavailable(err) {
		return fmt.Errorf("postgres: %s: %w: %w", operation, ledger.ErrUnavailable, err)
	}

	return fmt.Errorf("postgres: %s: %w", operation, err)
}

func classifyMigrationError(operation string, err error) error {
	if err == nil {
		return nil
	}

	if isMigrationUnavailable(err) {
		return fmt.Errorf("postgres: %s: %w: %w", operation, ledger.ErrUnavailable, err)
	}

	return fmt.Errorf("postgres: %s: %w", operation, err)
}

func isMigrationUnavailable(err error) bool {
	var dirty migrate.ErrDirty
	if errors.As(err, &dirty) {
		return false
	}

	if isUnavailable(err) {
		return true
	}

	var pointer *database.Error
	if errors.As(err, &pointer) && isUnavailable(pointer.OrigErr) {
		return true
	}

	var value database.Error

	return errors.As(err, &value) && isUnavailable(value.OrigErr)
}

func isDuplicateCandle(err error) bool {
	var pgErr *pgconn.PgError

	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode && pgErr.ConstraintName == candlesPrimaryKey
}

func isUnavailable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return unavailableSQLState(pgErr.Code)
	}

	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}

	var netErr net.Error

	return errors.As(err, &netErr) || pgconn.Timeout(err)
}

func unavailableSQLState(code string) bool {
	if len(code) < sqlStateClassLength {
		return false
	}

	switch code[:sqlStateClassLength] {
	case connectionClass, operatorClass, insufficientResClass:
		return true
	default:
		return false
	}
}

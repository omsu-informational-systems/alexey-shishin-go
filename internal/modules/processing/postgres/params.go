package postgres

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

const redactedPassword = "***"

type Params struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
	SSLMode  string
}

func (p Params) address() string {
	return net.JoinHostPort(p.Host, strconv.Itoa(p.Port))
}

func (p Params) DSN() string {
	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(p.User, p.Password),
		Host:   p.address(),
		Path:   "/" + p.Database,
	}
	if p.SSLMode != "" {
		query := url.Values{}
		query.Set("sslmode", p.SSLMode)
		dsn.RawQuery = query.Encode()
	}

	return dsn.String()
}

func (p Params) String() string {
	return fmt.Sprintf("postgres://%s@%s/%s", p.User, p.address(), p.Database)
}

func (p Params) redact(err error) error {
	if err == nil || p.Password == "" {
		return err
	}

	message := err.Error()
	for _, secret := range []string{p.Password, url.QueryEscape(p.Password), url.PathEscape(p.Password)} {
		message = strings.ReplaceAll(message, secret, redactedPassword)
	}

	return redactedError{message: message, cause: err}
}

type redactedError struct {
	message string
	cause   error
}

func (e redactedError) Error() string {
	return e.message
}

func (e redactedError) Unwrap() error {
	return e.cause
}

package service

import (
	"database/sql"
	"errors"

	"github.com/fishstick/internal/database/sqlc"
)

type Service struct {
	db *sql.DB
	q  *sqlc.Queries
}

func New(db *sql.DB) *Service {
	var q *sqlc.Queries
	if db != nil {
		q = sqlc.New(db)
	}
	return &Service{db: db, q: q}
}

// Failure keeps the public message separate from the internal cause.
type Failure struct {
	Code, Message string
	Details       any
	Cause         error
}

func (f *Failure) Error() string { return f.Message }

func (f *Failure) Unwrap() error { return f.Cause }

func internal(message string, err error) error {
	return &Failure{Code: "INTERNAL_ERROR", Message: message, Cause: err}
}

func invalid(message string) error { return &Failure{Code: "VALIDATION_ERROR", Message: message} }

func lookup(resource string, err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return &Failure{Code: "NOT_FOUND", Message: resource + " not found", Cause: err}
	}
	return internal("failed to load "+resource, err)
}

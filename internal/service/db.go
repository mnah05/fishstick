package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/fishstick/internal/database"
	"github.com/fishstick/internal/database/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *Service) begin(ctx context.Context) (*sql.Tx, *sqlc.Queries, error) {
	return database.BeginQueries(ctx, s.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func paginate[T any](rows []T, limit int32, cursor func(T) string) ([]T, *string) {
	if len(rows) <= int(limit) {
		return rows, nil
	}
	rows = rows[:limit]
	next := cursor(rows[len(rows)-1])
	return rows, &next
}

// SQL null wrappers converted to JSON-friendly pointers for responses.

func nullTimePtr(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	t := value.Time
	return &t
}

func nullStringPtr(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	s := value.String
	return &s
}

func nullUUIDPtr(value uuid.NullUUID) *string {
	if !value.Valid {
		return nil
	}
	s := value.UUID.String()
	return &s
}

func nullInt32Ptr(value sql.NullInt32) *int32 {
	if !value.Valid {
		return nil
	}
	n := value.Int32
	return &n
}

func nullRawMessage(value sql.Null[[]byte]) json.RawMessage {
	if !value.Valid {
		return nil
	}
	return json.RawMessage(value.V)
}

// JSON pointers converted to SQL null wrappers for writes.

func nullTime(value *time.Time) sql.NullTime {
	if value == nil {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: *value, Valid: true}
}

func nullString(value *string) sql.NullString {
	if value == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: *value, Valid: true}
}

func optionalString(s string) sql.NullString {
	return sql.NullString{String: s, Valid: s != ""}
}

func optionalID(id *uuid.UUID) uuid.NullUUID {
	if id == nil {
		return uuid.NullUUID{}
	}
	return uuid.NullUUID{UUID: *id, Valid: true}
}

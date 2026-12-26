package page

import (
	"errors"
	"strconv"

	"github.com/google/uuid"
)

const (
	DefaultLimit int32 = 50
	MaxLimit     int32 = 100
)

type Page struct {
	Limit  int32
	Cursor *uuid.UUID
}

func Parse(limit, cursor string) (Page, error) {
	p := Page{Limit: DefaultLimit}
	if limit != "" {
		n, err := strconv.ParseInt(limit, 10, 32)
		if err != nil || n < 1 {
			return Page{}, errors.New("limit must be a positive integer")
		}
		if n > int64(MaxLimit) {
			return Page{}, errors.New("limit must not exceed 100")
		}
		p.Limit = int32(n)
	}
	if cursor != "" {
		id, err := uuid.Parse(cursor)
		if err != nil {
			return Page{}, errors.New("cursor must be a UUID")
		}
		if id != uuid.Nil {
			p.Cursor = &id
		}
	}
	return p, nil
}

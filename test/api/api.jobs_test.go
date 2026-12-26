package api_test

import (
	"testing"

	"github.com/fishstick/internal/model/page"
)

func TestParseListCursorDefaults(t *testing.T) {
	t.Parallel()
	p, err := page.Parse("", "")
	if err != nil || p.Limit != page.DefaultLimit || p.Cursor != nil {
		t.Fatalf("limit=%d cursor=%v err=%v", p.Limit, p.Cursor, err)
	}
}

func TestParseListCursorRejectsHighLimit(t *testing.T) {
	t.Parallel()
	_, err := page.Parse("101", "")
	if err == nil {
		t.Fatal("expected error for limit > 100")
	}
}

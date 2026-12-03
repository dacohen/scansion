// Package pgxscan scans pgx result sets with scansion.
package pgxscan

import (
	"errors"

	"github.com/dacohen/scansion"
	"github.com/jackc/pgx/v5"
)

// Scanner wraps the pgx.Rows result set in Rows
type Scanner struct {
	Rows pgx.Rows
}

var _ scansion.Scanner = (*Scanner)(nil)

// NewScanner takes a pgx.Rows struct and returns a Scanner
func NewScanner(rows pgx.Rows) *Scanner {
	return &Scanner{
		Rows: rows,
	}
}

// Scan maps the wrapped Rows into the provided interface, then closes them.
// Unless exactly one result is expected (e.g. LIMIT 1 is used)
// a slice is the expected argument.
// It returns pgx.ErrNoRows if the result set is empty.
func (s *Scanner) Scan(v any) error {
	defer s.Rows.Close()

	err := scansion.NewRowsScanner(Rows(s.Rows)).Scan(v)
	if errors.Is(err, scansion.ErrNoRows) {
		return pgx.ErrNoRows
	}
	return err
}

// Rows adapts pgx.Rows to scansion.Rows.
func Rows(rows pgx.Rows) scansion.Rows {
	return pgxRows{rows}
}

type pgxRows struct {
	pgx.Rows
}

func (r pgxRows) Columns() ([]string, error) {
	descs := r.FieldDescriptions()
	names := make([]string, len(descs))
	for i, d := range descs {
		names[i] = d.Name
	}
	return names, nil
}

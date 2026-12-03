// Package stdlib scans database/sql result sets with scansion.
package stdlib

import (
	"database/sql"
	"errors"

	"github.com/dacohen/scansion"
)

// Scanner wraps the *sql.Rows result set in Rows
type Scanner struct {
	Rows *sql.Rows
}

var _ scansion.Scanner = (*Scanner)(nil)

// NewScanner takes a *sql.Rows struct and returns a Scanner
func NewScanner(rows *sql.Rows) *Scanner {
	return &Scanner{
		Rows: rows,
	}
}

// Scan maps the wrapped Rows into the provided interface, then closes them.
// Unless exactly one result is expected (e.g. LIMIT 1 is used)
// a slice is the expected argument.
// It returns sql.ErrNoRows if the result set is empty.
func (s *Scanner) Scan(v any) error {
	defer s.Rows.Close()

	err := scansion.NewRowsScanner(s.Rows).Scan(v)
	if errors.Is(err, scansion.ErrNoRows) {
		return sql.ErrNoRows
	}
	return err
}

// Scansion is a library for scanning SQL result sets into Go structs.
package scansion

import "errors"

// Scanner is generic interface for scanning from a DB.
// All supported library-specific scanners implement this.
type Scanner interface {
	Scan(v any) error
}

// Rows is the minimal result-set cursor scansion needs from a driver.
// Implement it to use scansion with a driver it doesn't support out of the box.
//
// *sql.Rows satisfies Rows directly.
type Rows interface {
	// Columns returns the result-set column names, in order.
	Columns() ([]string, error)
	// Next advances to the next row, returning false when there are no more
	// rows or an error occurred.
	Next() bool
	// Scan copies the current row's columns into dest. Each element of dest is
	// a non-nil pointer to a value of the field's type; for nullable columns it
	// is a pointer to a pointer, which should be set to nil for SQL NULL.
	Scan(dest ...any) error
	// Err returns any error encountered during iteration.
	Err() error
}

// ErrNoRows is returned by RowsScanner.Scan when the result set is empty.
// Driver-specific scanners return their driver's own error instead
// (pgx.ErrNoRows, sql.ErrNoRows).
var ErrNoRows = errors.New("scansion: no rows in result set")

// RowsScanner scans any Rows implementation.
// Unlike the driver-specific scanners, it does not close Rows; the caller owns them.
type RowsScanner struct {
	Rows Rows
}

// NewRowsScanner takes a Rows implementation and returns a RowsScanner.
func NewRowsScanner(rows Rows) *RowsScanner {
	return &RowsScanner{
		Rows: rows,
	}
}

// Scan maps the wrapped Rows into the provided interface.
// Unless exactly one result is expected (e.g. LIMIT 1 is used)
// a slice is the expected argument.
func (r *RowsScanner) Scan(v any) error {
	found, err := scanRows(r.Rows, v)
	if err == nil && !found {
		return ErrNoRows
	}
	return err
}

package scansion_test

import (
	"reflect"
	"testing"

	"github.com/dacohen/scansion"
	"github.com/dacohen/scansion/internal/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memRows is an in-memory scansion.Rows, standing in for a third-party driver.
type memRows struct {
	columns []string
	data    [][]any
	cur     int
}

var _ scansion.Rows = (*memRows)(nil)

func (m *memRows) Columns() ([]string, error) { return m.columns, nil }
func (m *memRows) Err() error                 { return nil }

func (m *memRows) Next() bool {
	m.cur++
	return m.cur <= len(m.data)
}

func (m *memRows) Scan(dest ...any) error {
	for i, src := range m.data[m.cur-1] {
		dv := reflect.ValueOf(dest[i]).Elem()
		if src == nil {
			dv.SetZero()
			continue
		}
		sv := reflect.ValueOf(src)
		if dv.Kind() == reflect.Pointer && sv.Type() != dv.Type() {
			p := reflect.New(dv.Type().Elem())
			p.Elem().Set(sv.Convert(dv.Type().Elem()))
			dv.Set(p)
			continue
		}
		dv.Set(sv.Convert(dv.Type()))
	}
	return nil
}

func TestRowsScanner(t *testing.T) {
	type pet struct {
		ID   int64  `db:"id,pk"`
		Name string `db:"name"`
	}
	type owner struct {
		ID   int64   `db:"id,pk"`
		Name string  `db:"name"`
		Nick *string `db:"nick"`
		Pets []pet   `db:"pets"`
	}

	t.Run("nested", func(t *testing.T) {
		rows := &memRows{
			columns: []string{"id", "name", "nick", "scan:pets", "id", "name"},
			data: [][]any{
				{1, "Ada", "ada", 0, 10, "Rex"},
				{1, "Ada", "ada", 0, 11, "Tom"},
				{2, "Bob", nil, 0, nil, nil}, // LEFT JOIN with no pets
			},
		}

		var owners []owner
		require.NoError(t, scansion.NewRowsScanner(rows).Scan(&owners))
		assert.Equal(t, []owner{
			{ID: 1, Name: "Ada", Nick: fixtures.ToPtr("ada"), Pets: []pet{{ID: 10, Name: "Rex"}, {ID: 11, Name: "Tom"}}},
			{ID: 2, Name: "Bob"},
		}, owners)
	})

	t.Run("no_rows", func(t *testing.T) {
		rows := &memRows{columns: []string{"id", "name"}}

		var o owner
		require.ErrorIs(t, scansion.NewRowsScanner(rows).Scan(&o), scansion.ErrNoRows)
	})
}

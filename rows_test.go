package scansion_test

import (
	"reflect"
	"testing"

	"github.com/dacohen/scansion"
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
			{ID: 1, Name: "Ada", Nick: new("ada"), Pets: []pet{{ID: 10, Name: "Rex"}, {ID: 11, Name: "Tom"}}},
			{ID: 2, Name: "Bob"},
		}, owners)
	})

	t.Run("no_rows", func(t *testing.T) {
		rows := &memRows{columns: []string{"id", "name"}}

		var o owner
		require.ErrorIs(t, scansion.NewRowsScanner(rows).Scan(&o), scansion.ErrNoRows)
	})
}

type cycleBook struct {
	ID     int64       `db:"id,pk"`
	Title  string      `db:"title"`
	Author cycleAuthor `db:"author"`
}

type cycleAuthor struct {
	ID    int64       `db:"id,pk"`
	Name  string      `db:"name"`
	Books []cycleBook `db:"books"`
}

func TestRowsScannerCycle(t *testing.T) {
	t.Run("author_root", func(t *testing.T) {
		rows := &memRows{
			columns: []string{"id", "name", "scan:books", "id", "title", "scan:books.author", "id", "name"},
			data: [][]any{
				{1, "Ada", 0, 10, "A", 0, 1, "Ada"},
				{1, "Ada", 0, 11, "B", 0, 1, "Ada"},
			},
		}

		var authors []cycleAuthor
		require.NoError(t, scansion.NewRowsScanner(rows).Scan(&authors))
		require.Len(t, authors, 1)
		require.Len(t, authors[0].Books, 2)
		assert.Equal(t, int64(1), authors[0].Books[0].Author.ID)
		assert.Equal(t, "Ada", authors[0].Books[0].Author.Name)
		assert.Equal(t, int64(1), authors[0].Books[1].Author.ID)
	})

	t.Run("book_root", func(t *testing.T) {
		rows := &memRows{
			columns: []string{"id", "title", "scan:author", "id", "name"},
			data: [][]any{
				{10, "A", 0, 1, "Ada"},
			},
		}

		var books []cycleBook
		require.NoError(t, scansion.NewRowsScanner(rows).Scan(&books))
		require.Len(t, books, 1)
		assert.Equal(t, int64(1), books[0].Author.ID)
		assert.Equal(t, "Ada", books[0].Author.Name)
	})
}

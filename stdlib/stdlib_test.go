package stdlib_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/dacohen/scansion/internal/fixtures"
	"github.com/dacohen/scansion/stdlib"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupSqlDb(t *testing.T, queries []string, tx *sql.Tx) {
	t.Helper()

	for _, query := range queries {
		_, err := tx.Exec(query)
		require.NoError(t, err)
	}
}

func TestSqlScan(t *testing.T) {
	dbUrl, ok := os.LookupEnv("DATABASE_URL")
	if !ok {
		dbUrl = "host=localhost user=postgres dbname=scansion_test"
	}

	for _, testCase := range fixtures.TestCases {
		t.Run(testCase.Name, func(t *testing.T) {
			db, err := sql.Open("pgx", dbUrl)
			require.NoError(t, err)
			defer db.Close()

			tx, err := db.Begin()
			require.NoError(t, err)
			defer tx.Rollback()

			setupSqlDb(t, fixtures.SetupQueries, tx)

			rows, err := tx.Query(testCase.Query)
			require.NoError(t, err)

			target := reflect.New(testCase.TargetType).Interface()
			err = stdlib.NewScanner(rows).Scan(target)
			require.NoError(t, err)
			expectedJson, err := json.MarshalIndent(testCase.Expected, "", "  ")
			require.NoError(t, err)
			actualJson, err := json.MarshalIndent(target, "", "  ")
			require.NoError(t, err)
			assert.Equal(t, string(expectedJson), string(actualJson))
		})
	}

	t.Run("no_rows", func(t *testing.T) {
		db, err := sql.Open("pgx", dbUrl)
		require.NoError(t, err)
		defer db.Close()

		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()

		setupSqlDb(t, fixtures.SetupQueries, tx)

		rows, err := tx.Query("SELECT * FROM books WHERE 1 = 0 LIMIT 1")
		require.NoError(t, err)

		var book fixtures.Book
		err = stdlib.NewScanner(rows).Scan(&book)
		require.ErrorIs(t, err, sql.ErrNoRows)
	})
}

func BenchmarkSqlScan(b *testing.B) {
	dbUrl, ok := os.LookupEnv("DATABASE_URL")
	if !ok {
		dbUrl = "host=localhost user=postgres dbname=scansion_test"
	}

	db, err := sql.Open("pgx", dbUrl)
	require.NoError(b, err)
	defer db.Close()

	type testStruct struct {
		Value int `db:"value,pk"`
	}

	tx, err := db.Begin()
	require.NoError(b, err)
	defer tx.Rollback()

	rows, err := tx.Query("SELECT generate_series AS value FROM generate_series(1, $1)", b.N)
	require.NoError(b, err)

	var numbers []testStruct
	err = stdlib.NewScanner(rows).Scan(&numbers)
	require.NoError(b, err)

	tx.Rollback()
}

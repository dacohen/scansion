package pgxscan_test

import (
	"context"
	"encoding/json"
	"net/netip"
	"os"
	"reflect"
	"testing"

	"github.com/dacohen/scansion/internal/fixtures"
	"github.com/dacohen/scansion/pgxscan"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupPgxDB(ctx context.Context, t *testing.T, queries []string, tx pgx.Tx) {
	t.Helper()

	for _, query := range queries {
		_, err := tx.Exec(ctx, query)
		require.NoError(t, err)
	}
}

func TestPgxScan(t *testing.T) {
	dbUrl, ok := os.LookupEnv("DATABASE_URL")
	if !ok {
		dbUrl = "host=localhost user=postgres dbname=scansion_test"
	}

	for _, testCase := range fixtures.TestCases {
		t.Run(testCase.Name, func(t *testing.T) {
			ctx := context.Background()
			db, err := pgx.Connect(ctx, dbUrl)
			require.NoError(t, err)
			defer db.Close(ctx)

			tx, err := db.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx)

			setupPgxDB(ctx, t, fixtures.SetupQueries, tx)

			rows, err := tx.Query(ctx, testCase.Query)
			require.NoError(t, err)

			target := reflect.New(testCase.TargetType).Interface()
			err = pgxscan.NewScanner(rows).Scan(target)
			require.NoError(t, err)
			expectedJson, err := json.MarshalIndent(testCase.Expected, "", "  ")
			require.NoError(t, err)
			actualJson, err := json.MarshalIndent(target, "", "  ")
			require.NoError(t, err)
			assert.Equal(t, string(expectedJson), string(actualJson))
		})
	}

	t.Run("no_rows", func(t *testing.T) {
		ctx := context.Background()
		db, err := pgx.Connect(ctx, dbUrl)
		require.NoError(t, err)
		defer db.Close(ctx)

		tx, err := db.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		setupPgxDB(ctx, t, fixtures.SetupQueries, tx)

		rows, err := tx.Query(ctx, "SELECT * FROM books WHERE 1 = 0 LIMIT 1")
		require.NoError(t, err)

		var book fixtures.Book
		err = pgxscan.NewScanner(rows).Scan(&book)
		require.ErrorIs(t, err, pgx.ErrNoRows)
	})

	t.Run("netip", func(t *testing.T) {
		ctx := context.Background()
		db, err := pgx.Connect(ctx, dbUrl)
		require.NoError(t, err)
		defer db.Close(ctx)

		type host struct {
			ID     int64        `db:"id,pk"`
			Addr   netip.Addr   `db:"addr"`
			Prefix netip.Prefix `db:"prefix"`
			Backup *netip.Addr  `db:"backup"`
		}

		rows, err := db.Query(ctx, `
			SELECT * FROM (VALUES
				(1, '10.0.0.1'::inet, '10.0.0.0/8'::cidr, '10.0.0.2'::inet),
				(2, '2001:db8::1'::inet, '2001:db8::/32'::cidr, NULL::inet)
			) AS t(id, addr, prefix, backup)
			ORDER BY id`)
		require.NoError(t, err)

		var hosts []host
		require.NoError(t, pgxscan.NewScanner(rows).Scan(&hosts))
		assert.Equal(t, []host{
			{
				ID:     1,
				Addr:   netip.MustParseAddr("10.0.0.1"),
				Prefix: netip.MustParsePrefix("10.0.0.0/8"),
				Backup: fixtures.ToPtr(netip.MustParseAddr("10.0.0.2")),
			},
			{
				ID:     2,
				Addr:   netip.MustParseAddr("2001:db8::1"),
				Prefix: netip.MustParsePrefix("2001:db8::/32"),
			},
		}, hosts)
	})
}

func BenchmarkPgxScan(b *testing.B) {
	dbUrl, ok := os.LookupEnv("DATABASE_URL")
	if !ok {
		dbUrl = "host=localhost user=postgres dbname=scansion_test"
	}

	ctx := context.Background()
	db, err := pgx.Connect(ctx, dbUrl)
	require.NoError(b, err)
	defer db.Close(ctx)

	type testStruct struct {
		Value int `db:"value,pk"`
	}

	tx, err := db.Begin(ctx)
	require.NoError(b, err)

	rows, err := tx.Query(ctx, "SELECT generate_series AS value FROM generate_series(1, $1)", b.N)
	require.NoError(b, err)

	var numbers []testStruct
	err = pgxscan.NewScanner(rows).Scan(&numbers)
	require.NoError(b, err)

	tx.Rollback(ctx)
}

func BenchmarkPgxScanNested(b *testing.B) {
	dbUrl, ok := os.LookupEnv("DATABASE_URL")
	if !ok {
		dbUrl = "host=localhost user=postgres dbname=scansion_test"
	}

	ctx := context.Background()
	db, err := pgx.Connect(ctx, dbUrl)
	require.NoError(b, err)
	defer db.Close(ctx)

	type child struct {
		ID   int64  `db:"id,pk"`
		Name string `db:"name"`
	}
	type parent struct {
		ID       int64   `db:"id,pk"`
		Name     string  `db:"name"`
		Children []child `db:"children"`
	}

	// 1000 parents x 10 children each
	const query = `SELECT p AS id, 'parent ' || p AS name,
		0 AS "scan:children", p * 10 + c AS id, 'child ' || c AS name
	FROM generate_series(1, 1000) p, generate_series(1, 10) c
	ORDER BY p, c`

	b.ResetTimer()
	for range b.N {
		rows, err := db.Query(ctx, query)
		require.NoError(b, err)

		var parents []parent
		err = pgxscan.NewScanner(rows).Scan(&parents)
		require.NoError(b, err)
		require.Len(b, parents, 1000)
	}
}

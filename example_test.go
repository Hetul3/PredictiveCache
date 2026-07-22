package predictivecache_test

import (
	"context"
	"database/sql"
	"log"

	"github.com/Hetul3/PredictiveCache"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func ExampleWrap() {
	db, err := sql.Open("pgx", "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	client, err := predictivecache.Wrap(
		db,
		predictivecache.DialectPostgres,
		predictivecache.WithPrefetchEnabled(true),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := predictivecache.WithSessionID(context.Background(), "request-123")
	ctx = predictivecache.WithRoute(ctx, "GET /users/:id")

	// Use client.QueryContext and client.ExecContext in place of the matching
	// database/sql methods. QueryContext returns *predictivecache.Rows.
	_ = ctx
}

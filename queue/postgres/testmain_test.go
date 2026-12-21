package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue/postgres"
	"github.com/evcorehq/testkit/testdb"
)

// TestMain starts PostgreSQL 19 for the integration tests and migrates
// their template database with the queue's migrations.
func TestMain(m *testing.M) { os.Exit(testdb.Run(m, up)) }

// up applies the queue's migrations in order, as the migration runner of
// evcorehq/ocpp does on start. fs.ReadDir returns the files sorted by name,
// which is version order.
func up(ctx context.Context, database *sql.DB) error {
	files, err := fs.ReadDir(postgres.Migrations(), ".")
	if err != nil {
		return fmt.Errorf("read migrations: %w", err)
	}

	for _, file := range files {
		script, err := fs.ReadFile(postgres.Migrations(), file.Name())
		if err != nil {
			return fmt.Errorf("read %s: %w", file.Name(), err)
		}

		_, err = database.ExecContext(ctx, string(script))
		if err != nil {
			return fmt.Errorf("apply %s: %w", file.Name(), err)
		}
	}

	return nil
}

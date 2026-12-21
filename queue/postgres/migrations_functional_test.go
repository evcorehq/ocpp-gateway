//go:build !unit && !integration

package postgres_test

import (
	"io/fs"
	"slices"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue/postgres"
)

func TestMigrations_AreAtTheRoot(t *testing.T) {
	t.Parallel()

	files, err := fs.Glob(postgres.Migrations(), "*.up.sql")
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}

	want := []string{"0001_queue.up.sql"}
	if !slices.Equal(files, want) {
		t.Errorf("migrations = %v, want %v", files, want)
	}
}

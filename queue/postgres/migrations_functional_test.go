//go:build !unit && !integration

package postgres_test

import (
	"io/fs"
	"slices"
	"testing"

	"github.com/evcorehq/ocpp-gateway/queue/postgres"
)

// golang-migrate skips a file with a wrong name and accepts a gap or a
// renamed file, so this list is the check. Add each new migration at the
// end, and never change a released line.
func TestMigrations_AreTheReleasedOnes(t *testing.T) {
	t.Parallel()

	files, err := fs.Glob(postgres.Migrations(), "*")
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}

	want := []string{"0001_queue.up.sql"}
	if !slices.Equal(files, want) {
		t.Errorf("migrations = %v, want %v", files, want)
	}
}

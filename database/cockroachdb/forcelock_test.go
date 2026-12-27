package cockroachdb

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/golang-migrate/migrate/v4/dktesting"
)

func TestForceLockTakesOverStaleLock(t *testing.T) {
	dktesting.ParallelTest(t, specs, func(t *testing.T, ci dktesting.ContainerInfo) {
		createDB(t, ci)

		ip, port, err := ci.Port(defaultPort)
		if err != nil {
			t.Fatal(err)
		}
		addr := fmt.Sprintf("cockroach://root@%v:%v/migrate?sslmode=disable", ip, port)

		// Leave a stale lock row behind, as if a previous run was killed while holding the lock.
		stale := &CockroachDb{}
		d, err := stale.Open(addr)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Lock(); err != nil {
			t.Fatal(err)
		}

		other := &CockroachDb{}
		if _, err := other.Open(addr); !errors.Is(err, database.ErrLocked) {
			t.Fatalf("opening without x-force-lock: got %v, want ErrLocked", err)
		}

		forced := &CockroachDb{}
		f, err := forced.Open(addr + "&x-force-lock=true")
		if err != nil {
			t.Fatalf("opening with x-force-lock=true: %v", err)
		}
		if err := f.Lock(); err != nil {
			t.Fatalf("Lock with x-force-lock=true: %v", err)
		}

		db, err := sql.Open("postgres", fmt.Sprintf("postgres://root@%v:%v/migrate?sslmode=disable", ip, port))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}()

		countRows := func() int {
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM " + DefaultLockTable).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		if n := countRows(); n != 1 {
			t.Fatalf("lock rows while held: got %d, want 1", n)
		}

		if err := f.Unlock(); err != nil {
			t.Fatal(err)
		}
		if n := countRows(); n != 0 {
			t.Fatalf("lock rows after Unlock: got %d, want 0", n)
		}
	})
}

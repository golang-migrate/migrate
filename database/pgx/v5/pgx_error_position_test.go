package pgx

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
)

// execErrConnector hands out connections whose Exec always fails with err, so
// that the error path of Run can be exercised without a running server.
type execErrConnector struct{ err error }

func (c execErrConnector) Connect(context.Context) (sqldriver.Conn, error) {
	return execErrConn{err: c.err}, nil
}

func (c execErrConnector) Driver() sqldriver.Driver { return execErrDriver{} }

type execErrDriver struct{}

func (execErrDriver) Open(string) (sqldriver.Conn, error) {
	return nil, errors.New("open is not supported")
}

type execErrConn struct{ err error }

func (c execErrConn) ExecContext(context.Context, string, []sqldriver.NamedValue) (sqldriver.Result, error) {
	return nil, c.err
}

func (c execErrConn) Prepare(string) (sqldriver.Stmt, error) {
	return nil, errors.New("prepare is not supported")
}

func (c execErrConn) Close() error { return nil }

func (c execErrConn) Begin() (sqldriver.Tx, error) {
	return nil, errors.New("begin is not supported")
}

// runWithPgError runs migration against a connection that fails with pgErr and
// returns the database.Error that Run reported.
func runWithPgError(t *testing.T, migration string, pgErr *pgconn.PgError) database.Error {
	t.Helper()

	db := sql.OpenDB(execErrConnector{err: pgErr})
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})

	p := &Postgres{conn: conn, config: &Config{}}

	err = p.Run(strings.NewReader(migration))
	if err == nil {
		t.Fatal("expected Run to return an error")
	}

	var dbErr database.Error
	if !errors.As(err, &dbErr) {
		t.Fatalf("expected a database.Error, got %T: %v", err, err)
	}

	return dbErr
}

func TestRunStatementErrorWithoutPosition(t *testing.T) {
	dbErr := runWithPgError(t, "CREATE TABLE users (id bigint);\n", &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.DuplicateTable,
		Message:  `relation "users" already exists`,
	})

	if dbErr.Line != 0 {
		t.Errorf("Line = %d, want 0 when the server reports no position", dbErr.Line)
	}
	if strings.Contains(dbErr.Err, "column") {
		t.Errorf("Err = %q, want no column when the server reports no position", dbErr.Err)
	}
}

func TestRunStatementErrorWithPosition(t *testing.T) {
	dbErr := runWithPgError(t, "SELECT 1;\nSELECT bogus;", &pgconn.PgError{
		Severity: "ERROR",
		Code:     pgerrcode.UndefinedColumn,
		Message:  `column "bogus" does not exist`,
		Position: 18,
	})

	if dbErr.Line != 2 {
		t.Errorf("Line = %d, want 2", dbErr.Line)
	}
	if !strings.Contains(dbErr.Err, "(column 8)") {
		t.Errorf("Err = %q, want it to report column 8", dbErr.Err)
	}
}

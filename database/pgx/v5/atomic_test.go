package pgx

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/golang-migrate/migrate/v4/dktesting"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

// TestAtomicStep runs the atomic step against each supported server, every case on its own database.
func TestAtomicStep(t *testing.T) {
	dktesting.ParallelTest(t, specs, func(t *testing.T, c dktesting.ContainerInfo) {
		for _, tc := range []struct {
			name string
			run  func(*testing.T, dktesting.ContainerInfo)
		}{
			{"up", testAtomicStepUp},
			{"down and force", testAtomicStepDownAndForce},
			{"down to nil", testAtomicStepDownToNil},
			{"string mode", testAtomicStepStringMode},
			{"runtime guard", testAtomicBatchRuntimeGuard},
			{"row guard", testAtomicBatchRowGuard},
			{"read back", testAtomicStepReadBack},
			{"failure after early end", testAtomicBatchFailureAfterEarlyEnd},
		} {
			t.Run(tc.name, func(t *testing.T) { tc.run(t, c) })
		}
	})
}

// atomicDBs numbers the databases that atomicDSN creates.
var atomicDBs atomic.Int64

// atomicDSN creates an empty database in container c and returns its URL.
func atomicDSN(t *testing.T, c dktesting.ContainerInfo) string {
	t.Helper()
	ip, port, err := c.FirstPort()
	if err != nil {
		t.Fatal(err)
	}
	addr := pgConnectionString(ip, port)
	db, err := sql.Open("pgx/v5", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	name := fmt.Sprintf("atomic_%d", atomicDBs.Add(1))
	if _, err := db.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	return strings.Replace(addr, "/postgres?", "/"+name+"?", 1)
}

// atomicOpt turns the atomic step on in a driver URL.
const atomicOpt = "x-atomic-step=true"

// TestHasAtomicStepMarker checks which migration bodies carry the atomic-step marker.
func TestHasAtomicStepMarker(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"first line", "-- migrate:atomic-step\nCREATE TABLE t (id int);", true},
		{"after license comments", "-- SPDX-License-Identifier: MIT\n\n-- migrate:atomic-step\nSELECT 1;", true},
		{"indented", "   -- migrate:atomic-step   \nSELECT 1;", true},
		{"absent", "-- other\nSELECT 1;", false},
		{"after a statement", "SELECT 1;\n-- migrate:atomic-step\n", false},
		{"suffix text", "-- migrate:atomic-step please\nSELECT 1;", false},
		{"empty", "", false},
		{"after line 255", strings.Repeat("-- l\n", 300) + "-- migrate:atomic-step\nSELECT 1;", true},
		{"carriage returns", "-- hdr\r-- migrate:atomic-step\rSELECT 1;", true},
		{"crlf", "-- hdr\r\n-- migrate:atomic-step\r\nSELECT 1;", true},
		{"end of body", "-- hdr\n-- migrate:atomic-step", true},
		{"after block comment", "/* SPDX-License-Identifier: MIT */\n-- migrate:atomic-step\nSELECT 1;", true},
		{"after multi-line block comment", "/*\n * license\n */\n\n-- migrate:atomic-step\nSELECT 1;", true},
		{"after nested block comment", "/* a /* b */ c */\n-- migrate:atomic-step\nSELECT 1;", true},
		{"carriage return after block comment", "/* hdr */\r-- migrate:atomic-step\rSELECT 1;", true},
		{"inside block comment", "/*\n-- migrate:atomic-step\n*/\nSELECT 1;", false},
		{"block comment before marker on its line", "/* x */ -- migrate:atomic-step\nSELECT 1;", false},
		{"after block and line comment on one line", "/* x */ -- note\n-- migrate:atomic-step\nSELECT 1;", true},
		{"unterminated block comment", "/* x\n-- migrate:atomic-step\n", false},
		{"after statement on a later line", "-- hdr\nSELECT 1;\n-- migrate:atomic-step\n", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := hasAtomicStepMarker(tc.body); got != tc.want {
				t.Fatalf("hasAtomicStepMarker = %v, want %v", got, tc.want)
			}
		})
	}
}

// Keywords that several scan cases expect.
const (
	wantCommit  = "COMMIT"
	wantEnd     = "END"
	wantPrepare = "PREPARE TRANSACTION"
)

type txControlCase struct {
	name    string
	body    string
	want    string
	wantErr bool
}

// TestTopLevelTxControl checks which leading keywords escape SQL quoting and nesting.
func TestTopLevelTxControl(t *testing.T) {
	t.Parallel()
	checkTxControl(t, []txControlCase{
		{"one byte over scan limit", "COMMIT;" + strings.Repeat(" ", maxLexBytes+1-len("COMMIT;")), "", true},
		{"plain ddl", "CREATE TABLE t (id int); ALTER TABLE t ADD COLUMN x int;", "", false},
		{"begin", "BEGIN; CREATE TABLE t (id int); COMMIT;", "BEGIN", false},
		{"commit late", "CREATE TABLE t (id int);\ncommit;", wantCommit, false},
		{"start transaction", "start transaction; SELECT 1;", "START", false},
		{"end", "SELECT 1; END;", wantEnd, false},
		{"rollback", "SELECT 1; ROLLBACK", "ROLLBACK", false},
		{"abort", "ABORT;", "ABORT", false},
		{"savepoint", "SELECT 1; SAVEPOINT s1;", "SAVEPOINT", false},
		{"release", "RELEASE SAVEPOINT s1;", "RELEASE", false},
		{"vertical tab before commit", "SELECT 1;\vCOMMIT;", wantCommit, false},
		{"prepare transaction after vertical tab", "PREPARE\vTRANSACTION 'x';", wantPrepare, false},
		{"line comment ends at carriage return", "SELECT 1; -- c\rCOMMIT;", wantCommit, false},
		{"prepare transaction after carriage return comment", "PREPARE -- c\rTRANSACTION 'x';", wantPrepare, false},
		{"keyword inside carriage return comment", "-- COMMIT;\rSELECT 1;", "", false},
		{"vertical tab inside string", "SELECT 'a;\vCOMMIT';", "", false},
		{"do block", "DO $$\nBEGIN\n  PERFORM 1;\nEND\n$$;", "", false},
		{"tagged dollar", "DO $body$ BEGIN COMMIT; END $body$;", "", false},
		{"line comment", "-- BEGIN;\nSELECT 1;", "", false},
		{"block comment nested", "/* a /* BEGIN; */ COMMIT; */ SELECT 1;", "", false},
		{"string", "SELECT 'x; COMMIT; y';", "", false},
		{"string doubled quote", "SELECT 'it''s; COMMIT';", "", false},
		{"escape string", "SELECT E'a\\'; COMMIT;';", "", false},
		{"doubled quote in escape string", `SELECT E'x''\'; COMMIT; --'`, "", false},
		{"quoted identifier", `CREATE TABLE "begin" (id int); SELECT "x;commit";`, "", false},
		{"keyword as column", "SELECT 1 AS commit;", "", false},
		{"parameter dollar", "PREPARE q(int) AS SELECT $1; COMMIT;", wantCommit, false},
		{"digit starts no dollar tag", "SELECT $1$; COMMIT; $1$", wantCommit, false},
		{"dollar inside identifiers", "CREATE TABLE a$t$ (id int); COMMIT; CREATE TABLE b$t$ (id int);", wantCommit, false},
		{"dollar identifier alone", "CREATE TABLE a$t$ (id int);", "", false},
		{"dollar identifier before quote", "SELECT x$e'a\\'; COMMIT; --';", wantCommit, false},
		{"begin atomic body", "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END;", "", false},
		{"begin atomic then commit", "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; COMMIT;", wantCommit, false},
		{"begin atomic lower case", "create procedure p() language sql begin atomic insert into t values (1); insert into t values (2); end;", "", false},
		{"begin atomic empty then end", "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC END; end;", wantEnd, false},
		{"begin atomic case end", "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END AS c; END; ROLLBACK;", "ROLLBACK", false},
		{"case end outside body", "SELECT CASE WHEN true THEN 1 END AS c; END;", wantEnd, false},
		{"unclosed case ends at semicolon", "SELECT CASE; END;", wantEnd, false},
		{"commit inside atomic body", "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; COMMIT; END;", wantCommit, false},
		{"begin atomic at statement start", "BEGIN ATOMIC; SELECT 1;", "BEGIN", false},
		{"begin atomic as select columns", "CREATE TABLE atomic_probe(id int); SELECT begin atomic FROM (VALUES (1)) AS t(begin); END; SELECT 1/0;", wantEnd, false},
		{"end alias inside atomic body", "CREATE FUNCTION atomic_alias() RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT 1 AS end; END;", "", false},
		{"end label and qualified end inside body", "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1 end; SELECT t.end FROM t; END;", "", false},
		{"or replace begin atomic body", "CREATE OR REPLACE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC SELECT 1; END;", "", false},
		{"begin atomic inside parentheses", "CREATE FUNCTION f(begin atomic) RETURNS int LANGUAGE sql RETURN 1; END;", wantEnd, false},
		{"routine head ends at semicolon", "CREATE FUNCTION f() RETURNS int LANGUAGE sql RETURN 1; SELECT begin atomic FROM (VALUES (1)) AS t(begin); END;", wantEnd, false},
		{"unterminated string", "SELECT 'x;", "", true},
		{"unterminated comment", "/* x", "", true},
		{"unterminated dollar", "DO $$ BEGIN", "", true},
		{"empty", "", "", false},
	})
}

// TestTopLevelTxControlPrepare covers PREPARE TRANSACTION 'gid' against a
// prepared statement named transaction (PostgreSQL TransactionStmt, PrepareStmt).
func TestTopLevelTxControlPrepare(t *testing.T) {
	t.Parallel()
	checkTxControl(t, []txControlCase{
		{"prepare transaction", "PREPARE TRANSACTION 'x';", wantPrepare, false},
		{"prepare statement", "PREPARE q AS SELECT 1; DEALLOCATE q;", "", false},
		{"prepare transaction after block comment", "CREATE TABLE p (id int); PREPARE/* c */TRANSACTION 'p';", wantPrepare, false},
		{"prepare transaction after nested comment", "PREPARE /* a /* b */ c */ TRANSACTION 'x';", wantPrepare, false},
		{"prepare transaction after line comment", "PREPARE -- c\nTRANSACTION 'x';", wantPrepare, false},
		{"prepare statement after comment", "PREPARE /* c */ q AS SELECT 1;", "", false},
		{"prepare unterminated comment", "PREPARE /* x", "", true},
		{"prepare lookahead stops at semicolon", "PREPARE;\nTRANSACTION;", "", false},
		{"dollar statement name", "PREPARE transaction$plan AS SELECT 1;", "", false},
		{"statement named transaction", "PREPARE transaction AS SELECT 1;", "", false},
		{"statement named transaction with types", "PREPARE transaction(int) AS SELECT $1;", "", false},
		{"statement named transaction space before types", "PREPARE transaction (int) AS SELECT $1;", "", false},
		{"statement named transaction after comment", "PREPARE transaction /* c */ AS SELECT 1;", "", false},
		{"statement named transaction then commit", "PREPARE transaction AS SELECT 1; COMMIT;", wantCommit, false},
		{"prepare transaction dollar gid", "PREPARE TRANSACTION $$x$$;", wantPrepare, false},
		{"prepare transaction escape gid", "PREPARE TRANSACTION E'x';", wantPrepare, false},
		{"prepare transaction without gid", "PREPARE TRANSACTION;", wantPrepare, false},
		{"prepare transaction unterminated comment", "PREPARE TRANSACTION /* gid", wantPrepare, false},
	})
}

// TestTopLevelTxControlStringContinuation follows PostgreSQL 17 scan.l quotecontinue.
func TestTopLevelTxControlStringContinuation(t *testing.T) {
	t.Parallel()
	checkTxControl(t, []txControlCase{
		{"continued E string hides commit", "SELECT E'x'\n'a\\'text';\nCOMMIT;\nSELECT 'tail'; --'\n", wantCommit, false},
		{"continued E string keeps escapes", "SELECT E'x'\n'a\\'; COMMIT; --';", "", false},
		{"continued E string across comments", "SELECT E'x' -- note\r\n\t -- c\r 'a\\'; COMMIT; --';", "", false},
		{"continued plain string keeps backslash literal", "SELECT 'x'\n'a\\'; COMMIT; --'", wantCommit, false},
		{"string without newline does not continue", "SELECT E'x' 'a\\'; COMMIT; --'", wantCommit, false},
	})
}

// checkTxControl runs each case through topLevelTxControl as a parallel subtest.
func checkTxControl(t *testing.T, cases []txControlCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := topLevelTxControl(tc.body)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("keyword = %q, want %q", got, tc.want)
			}
		})
	}
}

const auditDDL = `
DROP TABLE IF EXISTS schema_migrations, version_log, t1, t2 CASCADE;
CREATE TABLE schema_migrations (version bigint NOT NULL PRIMARY KEY, dirty boolean NOT NULL);
CREATE TABLE version_log (seq bigserial PRIMARY KEY, version bigint, dirty boolean);
CREATE FUNCTION log_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO version_log (version, dirty) VALUES (NEW.version, NEW.dirty); RETURN NEW; END $$;
CREATE TRIGGER log_version AFTER INSERT ON schema_migrations FOR EACH ROW EXECUTE FUNCTION log_version();
`

// resetDB opens dsn and recreates the migrations table with a trigger that logs every version row.
func resetDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx/v5", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec("DROP FUNCTION IF EXISTS log_version() CASCADE;" + auditDDL); err != nil {
		t.Fatal(err)
	}
	return db
}

// newMigrate builds a migrate instance over files on the atomic driver for dsn and query.
func newMigrate(t *testing.T, dsn, query string, files fstest.MapFS) *migrate.Migrate {
	t.Helper()
	src, err := iofs.New(files, ".")
	if err != nil {
		t.Fatal(err)
	}
	drv, err := (&Postgres{}).Open(driverURL(dsn, query))
	if err != nil {
		t.Fatal(err)
	}
	m, err := migrate.NewWithInstance("iofs", src, "pgx5", drv)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = m.Close() })
	return m
}

// driverURL turns a postgres:// DSN into the pgx5 driver URL with query added.
func driverURL(dsn, query string) string {
	u := "pgx5" + strings.TrimPrefix(dsn, "postgres")
	if query == "" {
		return u
	}
	if strings.Contains(u, "?") {
		return u + "&" + query
	}
	return u + "?" + query
}

// versionRow returns the single row of schema_migrations.
func versionRow(t *testing.T, db *sql.DB) (int, bool) {
	t.Helper()
	var v int
	var dirty bool
	if err := db.QueryRow("SELECT version, dirty FROM schema_migrations").Scan(&v, &dirty); err != nil {
		t.Fatal(err)
	}
	return v, dirty
}

// versionLog returns the logged version rows in insert order.
func versionLog(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query("SELECT version, dirty FROM version_log ORDER BY seq")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	var out []string
	for rows.Next() {
		var v int
		var dirty bool
		if err := rows.Scan(&v, &dirty); err != nil {
			t.Fatal(err)
		}
		mark := "f"
		if dirty {
			mark = "t"
		}
		out = append(out, strconv.Itoa(v)+","+mark)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(out, " ")
}

// tableExists reports whether the named table exists.
func tableExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var ok bool
	if err := db.QueryRow("SELECT to_regclass($1) IS NOT NULL", name).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

const marker = "-- SPDX-License-Identifier: MIT\n-- migrate:atomic-step\n"

func baseFiles() fstest.MapFS {
	return fstest.MapFS{
		"1_one.up.sql":   {Data: []byte("CREATE TABLE t1 (id int);")},
		"1_one.down.sql": {Data: []byte("DROP TABLE t1;")},
	}
}

// Version rows logged when only migration 1 ran, and when both ran.
const (
	logFirst = "1,t 1,f"
	logBoth  = logFirst + " 2,t 2,f"
)

// testAtomicStepUp runs marked and unmarked migrations through Up and checks each case's version rows and errors.
func testAtomicStepUp(t *testing.T, c dktesting.ContainerInfo) {
	dsn := atomicDSN(t, c)
	cases := []struct {
		name     string
		query    string
		up2      string
		wantErr  string
		wantVer  int
		wantLog  string
		wantT2   bool
		wantLine uint
	}{
		{"marked commits dirty and clean writes together", atomicOpt, marker + "CREATE TABLE t2 (id int);\nDO $$ BEGIN PERFORM 1; END $$;", "", 2, logBoth, true, 0},
		{"unmarked keeps legacy order", atomicOpt, "CREATE TABLE t2 (id int);", "", 2, logBoth, true, 0},
		{"option off ignores marker", "", marker + "CREATE TABLE t2 (id int);", "", 2, logBoth, true, 0},
		{"option off marked failure leaves dirty", "", marker + "CREATE TABLE t2 (id int);\nSELECT nosuchcol FROM t1;", "nosuchcol", 2, "1,t 1,f 2,t", false, 4},
		{"marked failure leaves previous clean", atomicOpt, marker + "CREATE TABLE t2 (id int);\nSELECT nosuchcol FROM t1;", "nosuchcol", 1, logFirst, false, 4},
		{"marked tx control refused before run", atomicOpt, marker + "BEGIN;\nCREATE TABLE t2 (id int);\nCOMMIT;", "atomic step refused: BEGIN", 1, logFirst, false, 0},
		{"marked reset all rolls back whole", atomicOpt, marker + "CREATE TABLE t2 (id int);\nRESET ALL;", atomicGuardText, 1, logFirst, false, 0},
		{"marked reset setting rolls back whole", atomicOpt, marker + "CREATE TABLE t2 (id int);\nRESET migrate.atomic_step;", atomicGuardText, 1, logFirst, false, 0},
		{"unmarked failure leaves dirty", atomicOpt, "CREATE TABLE t2 (id int);\nSELECT nosuchcol FROM t1;", "nosuchcol", 2, "1,t 1,f 2,t", false, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := resetDB(t, dsn)
			files := baseFiles()
			files["2_two.up.sql"] = &fstest.MapFile{Data: []byte(tc.up2)}
			files["2_two.down.sql"] = &fstest.MapFile{Data: []byte(marker + "DROP TABLE t2;")}
			m := newMigrate(t, dsn, tc.query, files)
			err := m.Up()
			checkErr(t, err, tc.wantErr, tc.wantLine)
			if v, _ := versionRow(t, db); v != tc.wantVer {
				t.Fatalf("version = %d, want %d", v, tc.wantVer)
			}
			if got := versionLog(t, db); got != tc.wantLog {
				t.Fatalf("version log = %q, want %q", got, tc.wantLog)
			}
			if got := tableExists(t, db, "t2"); got != tc.wantT2 {
				t.Fatalf("t2 exists = %v, want %v", got, tc.wantT2)
			}
		})
	}
}

// must fails the test on a non-nil error.
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// checkErr checks that err matches want (no error when want is empty) and, when wantLine is set, the reported line.
func checkErr(t *testing.T, err error, want string, wantLine uint) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatalf("Up: %v", err)
		}
		return
	}
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Up err = %v, want %q", err, want)
	}
	var dbErr database.Error
	if wantLine != 0 && (!errors.As(err, &dbErr) || dbErr.Line != wantLine) {
		t.Fatalf("Up err line = %d, want %d (%v)", dbErr.Line, wantLine, err)
	}
}

// testAtomicStepDownAndForce checks Down to the nil version and Force under the atomic step, with the logged version rows.
func testAtomicStepDownAndForce(t *testing.T, c dktesting.ContainerInfo) {
	dsn := atomicDSN(t, c)
	db := resetDB(t, dsn)
	files := baseFiles()
	files["2_two.up.sql"] = &fstest.MapFile{Data: []byte(marker + "CREATE TABLE t2 (id int);")}
	files["2_two.down.sql"] = &fstest.MapFile{Data: []byte(marker + "DROP TABLE t2;")}
	m := newMigrate(t, dsn, atomicOpt, files)
	must(t, m.Up())
	must(t, m.Steps(-1))
	if v, dirty := versionRow(t, db); v != 1 || dirty || tableExists(t, db, "t2") {
		t.Fatalf("after down: (%d, %v), t2 %v", v, dirty, tableExists(t, db, "t2"))
	}
	must(t, m.Steps(-1))
	if tableExists(t, db, "t1") {
		t.Fatal("t1 still exists after down to nil version")
	}
	must(t, m.Force(2))
	if v, dirty := versionRow(t, db); v != 2 || dirty {
		t.Fatalf("after force: (%d, %v)", v, dirty)
	}
	want := "1,t 1,f 2,t 2,f 1,t 1,f -1,t 2,f"
	if got := versionLog(t, db); got != want {
		t.Fatalf("version log = %q, want %q", got, want)
	}
}

// TestAtomicSetVersionStashesNil checks which dirty versions SetVersion defers under the atomic step.
func TestAtomicSetVersionStashesNil(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		version int
		want    bool
	}{
		{"nil version", database.NilVersion, true},
		{"below nil", database.NilVersion - 1, false},
		{"zero", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := &Postgres{config: &Config{AtomicStep: true}}
			if got := p.atomicSetVersion(tc.version, true); got != tc.want || p.atomicHasPending != tc.want {
				t.Fatalf("atomicSetVersion(%d, true) = %v pending %v, want %v", tc.version, got, p.atomicHasPending, tc.want)
			}
		})
	}
}

// TestAtomicSetVersionDifferentTarget keeps the clean write for a different version.
func TestAtomicSetVersionDifferentTarget(t *testing.T) {
	t.Parallel()
	p := &Postgres{atomicDone: true, atomicVersion: 2}
	if p.atomicSetVersion(3, false) {
		t.Fatal("skipped clean write for version 3 after committing version 2")
	}
}

// testAtomicStepDownToNil covers a marked down file whose target is the nil
// version: a failure keeps version 1 clean, a success leaves no row; the log
// keeps only the batch's leading dirty -1 write, which the batch then removes.
func testAtomicStepDownToNil(t *testing.T, c dktesting.ContainerInfo) {
	dsn := atomicDSN(t, c)
	db := resetDB(t, dsn)
	files := baseFiles()
	files["1_one.down.sql"] = &fstest.MapFile{Data: []byte(marker + "DROP TABLE t1;\nSELECT nosuchcol FROM version_log;")}
	must(t, newMigrate(t, dsn, atomicOpt, files).Up())
	checkErr(t, newMigrate(t, dsn, atomicOpt, files).Steps(-1), "nosuchcol", 4)
	if v, dirty := versionRow(t, db); v != 1 || dirty || !tableExists(t, db, "t1") {
		t.Fatalf("after failed down: (%d, %v), t1 %v", v, dirty, tableExists(t, db, "t1"))
	}
	files["1_one.down.sql"] = &fstest.MapFile{Data: []byte(marker + "DROP TABLE t1;")}
	must(t, newMigrate(t, dsn, atomicOpt, files).Steps(-1))
	var rows int
	if err := db.QueryRow("SELECT count(*) FROM schema_migrations").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 || tableExists(t, db, "t1") {
		t.Fatalf("after down: %d version rows, t1 %v", rows, tableExists(t, db, "t1"))
	}
	if got, want := versionLog(t, db), "1,t 1,f -1,t"; got != want {
		t.Fatalf("version log = %q, want %q", got, want)
	}
}

// openGuardDriver opens an atomic-step driver on a fresh database whose
// version row is (1, false).
func openGuardDriver(t *testing.T, c dktesting.ContainerInfo) (*Postgres, *sql.DB) {
	t.Helper()
	dsn := atomicDSN(t, c)
	db := resetDB(t, dsn)
	if _, err := db.Exec("INSERT INTO schema_migrations VALUES (1, false)"); err != nil {
		t.Fatal(err)
	}
	d, err := (&Postgres{}).Open(driverURL(dsn, atomicOpt))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d.(*Postgres), db
}

// testAtomicStepStringMode rejects a marked migration before it changes the schema or version.
func testAtomicStepStringMode(t *testing.T, c dktesting.ContainerInfo) {
	p, db := openGuardDriver(t, c)
	ctx := t.Context()
	// PostgreSQL 19 rejects SET standard_conforming_strings = off, so shadow the lookup on the driver connection.
	_, err := p.conn.ExecContext(ctx, `
		CREATE SCHEMA legacy;
		CREATE FUNCTION legacy.current_setting(text) RETURNS text LANGUAGE SQL RETURN 'off';
		SET search_path = public, legacy, pg_catalog;`)
	must(t, err)
	var mode string
	must(t, p.conn.QueryRowContext(ctx, "SELECT current_setting('standard_conforming_strings') FROM schema_migrations").Scan(&mode))
	if mode != "off" {
		t.Fatalf("standard_conforming_strings = %q, want off", mode)
	}
	must(t, p.SetVersion(2, true))
	err = p.Run(strings.NewReader(marker + "CREATE TABLE t2 (id int);"))
	if dbErr, ok := errors.AsType[database.Error](err); !ok || !errors.Is(dbErr.OrigErr, ErrAtomicStepStringMode) {
		t.Fatalf("Run err = %v, want ErrAtomicStepStringMode", err)
	}
	if v, dirty := versionRow(t, db); v != 1 || dirty {
		t.Fatalf("version = (%d, %v), want (1, false)", v, dirty)
	}
	if tableExists(t, db, "t2") {
		t.Fatal("t2 exists after string mode refusal")
	}
}

// testAtomicBatchRuntimeGuard drives the batch past the static scan: a body
// that commits early fails the guard and keeps the committed dirty row, and a
// body that clears the setting rolls back whole.
func testAtomicBatchRuntimeGuard(t *testing.T, c dktesting.ContainerInfo) {
	p, db := openGuardDriver(t, c)
	body := "CREATE TABLE t2 (id int); COMMIT; SELECT 1"
	batch, off := p.atomicBatch(body, 2)
	if err := p.execStatement(batch, []byte(body), off); err == nil || !strings.Contains(err.Error(), atomicGuardText) {
		t.Fatalf("batch err = %v, want %q", err, atomicGuardText)
	}
	if v, dirty := versionRow(t, db); v != 2 || !dirty {
		t.Fatalf("version = (%d, %v), want (2, true)", v, dirty)
	}
	// A body the scan accepts that clears the setting must roll back whole.
	guardErr := p.runAtomic([]byte("CREATE TABLE t3 (id int); SELECT set_config('"+atomicStepSetting+"', '', true);"), 3)
	if guardErr == nil || !strings.Contains(guardErr.Error(), atomicGuardText) {
		t.Fatalf("runAtomic err = %v, want %q", guardErr, atomicGuardText)
	}
	if v, dirty := versionRow(t, db); v != 2 || !dirty {
		t.Fatalf("version after guard = (%d, %v), want (2, true)", v, dirty)
	}
	if tableExists(t, db, "t3") {
		t.Fatal("t3 exists: the guard did not roll the body back")
	}
}

// testAtomicBatchRowGuard drives a body the setting guard passes that drops the
// clean write: the row guard must fail the batch and roll the body back, so no
// rule survives and the version row stays as it was.
func testAtomicBatchRowGuard(t *testing.T, c dktesting.ContainerInfo) {
	p, db := openGuardDriver(t, c)
	rule := "CREATE RULE keep_clean_out AS ON INSERT TO schema_migrations DO INSTEAD NOTHING;"
	if err := p.runAtomic([]byte(rule), 2); err == nil || !strings.Contains(err.Error(), atomicRowGuardText) {
		t.Fatalf("runAtomic err = %v, want %q", err, atomicRowGuardText)
	}
	var rules int
	if err := db.QueryRow("SELECT count(*) FROM pg_rules WHERE rulename = 'keep_clean_out'").Scan(&rules); err != nil {
		t.Fatal(err)
	}
	if rules != 0 {
		t.Fatal("rule keep_clean_out exists: the row guard did not roll the body back")
	}
	if v, dirty := versionRow(t, db); v != 1 || dirty {
		t.Fatalf("version after the row guard = (%d, %v), want (1, false)", v, dirty)
	}
}

// testAtomicStepReadBack changes the row at commit, after both batch guards pass.
func testAtomicStepReadBack(t *testing.T, c dktesting.ContainerInfo) {
	cases := []struct {
		name    string
		update  string
		version int
		dirty   bool
	}{
		{"dirty", "dirty = true", 2, true},
		{"wrong clean version", "version = 3", 3, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, db := openGuardDriver(t, c)
			body := `CREATE TABLE t2 (id int);
CREATE FUNCTION change_version() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE schema_migrations SET ` + tc.update + `; RETURN NULL; END $$;
CREATE CONSTRAINT TRIGGER change_version AFTER INSERT ON schema_migrations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NOT NEW.dirty) EXECUTE FUNCTION change_version();`
			want := fmt.Sprintf("recorded (version %d, dirty %v)", tc.version, tc.dirty)
			if err := p.runAtomic([]byte(body), 2); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("runAtomic err = %v, want %q", err, want)
			}
			if v, dirty := versionRow(t, db); v != tc.version || dirty != tc.dirty {
				t.Fatalf("version after the deferred trigger = (%d, %v), want (%d, %v)", v, dirty, tc.version, tc.dirty)
			}
			if !tableExists(t, db, "t2") {
				t.Fatal("t2 missing: the batch did not commit, so the read-back was not reached")
			}
		})
	}
}

// testAtomicBatchFailureAfterEarlyEnd covers the failure path the read-back
// never sees: the batch's leading dirty write is committed by the early end.
func testAtomicBatchFailureAfterEarlyEnd(t *testing.T, c dktesting.ContainerInfo) {
	p, db := openGuardDriver(t, c)
	body := "CREATE TABLE t2 (id int); COMMIT; SELECT 1/0"
	batch, off := p.atomicBatch(body, 2)
	if err := p.execStatement(batch, []byte(body), off); err == nil {
		t.Fatal("batch err = nil, want division by zero")
	}
	if v, dirty := versionRow(t, db); v != 2 || !dirty {
		t.Fatalf("version after failure past early end = (%d, %v), want (2, true)", v, dirty)
	}
	if !tableExists(t, db, "t2") {
		t.Fatal("t2 missing: the early end did not commit")
	}
}

// TestAtomicStepRefusesMultiStatement needs no server: both refusals come before the ping.
func TestAtomicStepRefusesMultiStatement(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://127.0.0.1:1/none"
	_, err := (&Postgres{}).Open(driverURL(dsn, atomicOpt+"&x-multi-statement=true"))
	if !errors.Is(err, ErrAtomicStepMultiStatement) {
		t.Fatalf("Open err = %v, want ErrAtomicStepMultiStatement", err)
	}
	_, err = (&Postgres{}).Open(driverURL(dsn, "x-atomic-step=maybe"))
	if err == nil || !strings.Contains(err.Error(), "unable to parse option x-atomic-step") {
		t.Fatalf("Open err = %v, want a parse error for x-atomic-step", err)
	}
}

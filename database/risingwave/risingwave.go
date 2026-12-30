package risingwave

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	nurl "net/url"
	"strings"
	"sync/atomic"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/lib/pq"
)

var _ database.Driver = (*RisingWave)(nil)

func init() {
	rw := &RisingWave{}
	database.Register("risingwave", rw)
	database.Register("rw", rw)
}

type ObjectType int

const (
	DefaultMigrationsTable = "schema_migrations"

	ObjectTypeConnection ObjectType = iota
	ObjectTypeFunction
	ObjectTypeMaterializedView
	ObjectTypeSecret
	ObjectTypeSink
	ObjectTypeSource
	ObjectTypeTable
	ObjectTypeView
)

var (
	ErrNoSchema  = errors.New("no schema")
	ErrNilConfig = errors.New("no config")

	DropObjects = []ObjectType{
		ObjectTypeTable,
		ObjectTypeMaterializedView,
		ObjectTypeView,
		ObjectTypeSource,
		ObjectTypeSink,
		ObjectTypeFunction,
		ObjectTypeConnection,
		ObjectTypeSecret}
)

type Config struct {
	SchemaName      string
	MigrationsTable string
}

type RisingWave struct {
	db       *sql.DB
	conn     *sql.Conn
	isLocked atomic.Bool
	config   *Config
}

func WithInstance(db *sql.DB, config *Config) (database.Driver, error) {
	if config == nil {
		return nil, ErrNilConfig
	}

	ctx := context.Background()

	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}

	if err = conn.PingContext(ctx); err != nil {
		return nil, err
	}

	if config.SchemaName == "" {
		query := `SELECT CURRENT_SCHEMA()`
		var schemaName sql.NullString
		if err := conn.QueryRowContext(ctx, query).Scan(&schemaName); err != nil {
			return nil, &database.Error{OrigErr: err, Query: []byte(query)}
		}

		if !schemaName.Valid {
			return nil, ErrNoSchema
		}

		config.SchemaName = schemaName.String
	}

	if len(config.MigrationsTable) == 0 {
		config.MigrationsTable = DefaultMigrationsTable
	}

	rw := &RisingWave{
		db:       db,
		conn:     conn,
		isLocked: atomic.Bool{},
		config:   config,
	}

	if err = rw.ensureVersionTable(); err != nil {
		return nil, err
	}

	return rw, nil
}

func (rw *RisingWave) Open(url string) (database.Driver, error) {
	purl, err := nurl.Parse(url)
	if err != nil {
		return nil, err
	}

	purl.Scheme = "postgres"

	//risingwave is wire-compatible with postgres
	db, err := sql.Open("postgres", migrate.FilterCustomQuery(purl).String())
	if err != nil {
		return nil, err
	}

	migrationsTable := purl.Query().Get("x-migrations-table")
	if len(migrationsTable) == 0 {
		migrationsTable = DefaultMigrationsTable
	}

	return WithInstance(db, &Config{
		MigrationsTable: migrationsTable,
	})
}

func (rw *RisingWave) Close() error {
	var (
		connErr error
		dbErr   error
	)
	if rw.conn != nil {
		connErr = rw.conn.Close()
	}
	if rw.db != nil {
		dbErr = rw.db.Close()
	}
	if connErr != nil || dbErr != nil {
		return fmt.Errorf("conn: %v, dbErr: %v", connErr, dbErr)
	}
	return nil
}

// RisingWave does not support advisory lock functions
func (rw *RisingWave) Lock() error {
	if swapped := rw.isLocked.CompareAndSwap(false, true); !swapped {
		return database.ErrLocked
	}

	return nil
}

func (rw *RisingWave) Unlock() error {
	if swapped := rw.isLocked.CompareAndSwap(true, false); !swapped {
		return database.ErrNotLocked
	}
	return nil
}

func (rw *RisingWave) Run(migration io.Reader) error {
	q, err := io.ReadAll(migration)
	if err != nil {
		return err
	}

	_, err = rw.conn.ExecContext(context.Background(), string(q))
	if err != nil {
		return &database.Error{Err: "migration failed", OrigErr: err, Query: q}
	}
	// make the migration's writes visible before the next migration runs
	return rw.flush()
}

// flush waits until all pending writes are committed. RisingWave makes writes
// visible to reads only at the next checkpoint, without this, a read operation
// shortly after a write returns stale data
func (rw *RisingWave) flush() error {
	if _, err := rw.conn.ExecContext(context.Background(), `FLUSH`); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(`FLUSH`)}
	}
	return nil
}

func (rw *RisingWave) SetVersion(version int, dirty bool) error {
	// use the same PK because MigrationsTable is created with ON CONFLICT OVERWRITE, guaranteeing the latest version is saved without using transactions
	q := `INSERT INTO ` + rw.prependSchemaName(rw.config.MigrationsTable) + ` (id, version, dirty) VALUES (1, $1, $2)`
	if _, err := rw.conn.ExecContext(context.Background(), q, version, dirty); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(q)}
	}
	// make the new version visible to Version
	return rw.flush()
}

func (rw *RisingWave) Version() (version int, dirty bool, err error) {
	q := `SELECT version, dirty FROM ` + rw.prependSchemaName(rw.config.MigrationsTable) + ` LIMIT 1`
	err = rw.conn.QueryRowContext(context.Background(), q).Scan(&version, &dirty)
	switch {
	case err == sql.ErrNoRows:
		return database.NilVersion, false, nil
	case err != nil:
		if e, ok := err.(*pq.Error); ok {
			if e.Code.Name() == "undefined_table" {
				return database.NilVersion, false, nil
			}
		}
		return 0, false, &database.Error{OrigErr: err, Query: []byte(q)}
	default:
		return version, dirty, nil
	}
}

func (rw *RisingWave) Drop() (err error) {
	// list each type right before dropping it, objects removed by an earlier CASCADE are no longer listed
	for _, ot := range DropObjects {
		var objects []dbObject
		objects, err = rw.listObjects(ot)
		if err != nil {
			return err
		}

		err = rw.dropObjects(ot, objects)
		if err != nil {
			return err
		}
	}

	return nil
}

func (rw *RisingWave) ensureVersionTable() (err error) {
	if err = rw.Lock(); err != nil {
		return err
	}

	defer func() {
		if e := rw.Unlock(); e != nil {
			err = errors.Join(err, e)
		}
	}()

	// This block checks whether the `MigrationsTable` already exists. This is useful because it allows read only postgres
	// users to also check the current version of the schema. Previously, even if `MigrationsTable` existed, the
	// `CREATE TABLE IF NOT EXISTS...` query would fail because the user does not have the CREATE permission.
	// Taken from https://github.com/mattes/migrate/blob/master/database/postgres/postgres.go#L258
	query := `SELECT COUNT(1) FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2 LIMIT 1`
	row := rw.conn.QueryRowContext(context.Background(), query, rw.config.SchemaName, rw.config.MigrationsTable)

	var count int
	err = row.Scan(&count)
	if err != nil {
		return &database.Error{OrigErr: err, Query: []byte(query)}
	}

	if count == 1 {
		return nil
	}

	// ON CONFLICT OVERWRITE is important here because of how entries with conflicting PKs are handled in RisingWave https://docs.risingwave.com/sql/commands/sql-create-table#pk-conflict-behavior
	// because only read-only transactions are supported, this is the safest alternative to ensure SetVersion stores data and avoids a crash window
	query = `CREATE TABLE IF NOT EXISTS ` + rw.prependSchemaName(rw.config.MigrationsTable) + ` (id INT PRIMARY KEY, version BIGINT NOT NULL, dirty BOOL NOT NULL) ON CONFLICT OVERWRITE`
	if _, err = rw.conn.ExecContext(context.Background(), query); err != nil {
		return &database.Error{OrigErr: err, Query: []byte(query)}
	}
	return nil
}

func (rw *RisingWave) prependSchemaName(table string) string {
	return pq.QuoteIdentifier(rw.config.SchemaName) + "." + pq.QuoteIdentifier(table)
}

// dbObject represents an object living in the configured schema
type dbObject struct {
	// Name column returned by SHOW, schema qualified and already quoted
	Name string
	// Args column returned by SHOW FUNCTIONS e.g. integer, character varying
	// Argument types are needed to identify which function to drop in case of overloading
	// Empty for all other object types
	Args string
}

// listObjects lists all objects of the given type in the configured schema
func (rw *RisingWave) listObjects(ot ObjectType) (objects []dbObject, err error) {
	query := rw.buildShowQuery(ot)
	rows, err := rw.conn.QueryContext(context.Background(), query)
	if err != nil {
		return nil, &database.Error{OrigErr: err, Query: []byte(query)}
	}
	defer func() {
		if errClose := rows.Close(); errClose != nil {
			err = errors.Join(err, errClose)
		}
	}()

	// SHOW returns a varying number of columns, Name is always the first one
	// and Arguments the second one for SHOW FUNCTIONS
	cols, err := rows.Columns()
	if err != nil {
		return nil, &database.Error{OrigErr: err, Query: []byte(query)}
	}
	values := make([]sql.NullString, len(cols))
	dest := make([]any, len(cols))
	for i := range values {
		dest[i] = &values[i]
	}

	objects = make([]dbObject, 0)
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, &database.Error{OrigErr: err, Query: []byte(query)}
		}
		o := dbObject{Name: values[0].String}
		if ot == ObjectTypeFunction && len(values) > 1 {
			//get function argument types for removal in case of overloading
			o.Args = values[1].String
		}
		if len(o.Name) > 0 {
			objects = append(objects, o)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, &database.Error{OrigErr: err, Query: []byte(query)}
	}

	return objects, nil
}

func (rw *RisingWave) dropObjects(ot ObjectType, objects []dbObject) error {
	for _, o := range objects {
		query := rw.buildDropQuery(ot, o)
		if _, err := rw.conn.ExecContext(context.Background(), query); err != nil {
			return &database.Error{OrigErr: err, Query: []byte(query)}
		}
	}
	return nil
}

func (rw *RisingWave) buildShowQuery(ot ObjectType) string {
	var queryBuilder strings.Builder
	queryBuilder.WriteString("SHOW")
	queryBuilder.WriteString(" ")

	switch ot {
	case ObjectTypeConnection:
		queryBuilder.WriteString("CONNECTIONS")
	case ObjectTypeFunction:
		queryBuilder.WriteString("FUNCTIONS")
	case ObjectTypeMaterializedView:
		queryBuilder.WriteString("MATERIALIZED VIEWS")
	case ObjectTypeSecret:
		queryBuilder.WriteString("SECRETS")
	case ObjectTypeSink:
		queryBuilder.WriteString("SINKS")
	case ObjectTypeSource:
		queryBuilder.WriteString("SOURCES")
	case ObjectTypeTable:
		queryBuilder.WriteString("TABLES")
	case ObjectTypeView:
		queryBuilder.WriteString("VIEWS")
	}

	//append ' FROM "<schema>"' to all queries
	queryBuilder.WriteString(" FROM " + pq.QuoteIdentifier(rw.config.SchemaName))
	return queryBuilder.String()
}

// buildDropQuery uses the name as returned by SHOW, it is already schema qualified and quoted
func (rw *RisingWave) buildDropQuery(ot ObjectType, o dbObject) string {
	var (
		queryBuilder  strings.Builder
		appendCascade = true
		name          = o.Name
	)
	queryBuilder.WriteString("DROP")
	queryBuilder.WriteString(" ")
	switch ot {
	case ObjectTypeConnection:
		queryBuilder.WriteString("CONNECTION IF EXISTS " + name)
		appendCascade = false // CASCADE is not supported for iceberg connections (v3.1) https://docs.risingwave.com/sql/commands/sql-drop-connection#parameters
	case ObjectTypeFunction:
		// specify function argument types for removal in case of function overloading
		// if arguments are not specified and 2 functions are overloaded, it throws an error
		queryBuilder.WriteString("FUNCTION IF EXISTS " + name + "(" + o.Args + ")")
	case ObjectTypeMaterializedView:
		queryBuilder.WriteString("MATERIALIZED VIEW IF EXISTS " + name)
	case ObjectTypeSecret:
		queryBuilder.WriteString("SECRET " + name) // no support for IF EXISTS https://docs.risingwave.com/sql/commands/sql-drop-secret
		appendCascade = false
	case ObjectTypeSink:
		queryBuilder.WriteString("SINK IF EXISTS " + name)
	case ObjectTypeSource:
		queryBuilder.WriteString("SOURCE IF EXISTS " + name)
	case ObjectTypeTable:
		queryBuilder.WriteString("TABLE IF EXISTS " + name)
	case ObjectTypeView:
		queryBuilder.WriteString("VIEW IF EXISTS " + name)
	}

	if appendCascade {
		queryBuilder.WriteString(" ")
		queryBuilder.WriteString("CASCADE")
	}

	return queryBuilder.String()
}

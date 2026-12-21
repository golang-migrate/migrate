// Package pgx is a deprecated alias of [github.com/golang-migrate/migrate/v4/database/pgx].
//
// Deprecated: database/pgx is now built on pgx/v5 and registers the pgx5 scheme.
// Import github.com/golang-migrate/migrate/v4/database/pgx instead.
package pgx

import (
	"database/sql"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/golang-migrate/migrate/v4/database/pgx"
)

// Deprecated: use the identically named identifiers in database/pgx.
var (
	DefaultMigrationsTable       = pgx.DefaultMigrationsTable
	DefaultMultiStatementMaxSize = pgx.DefaultMultiStatementMaxSize

	ErrNilConfig      = pgx.ErrNilConfig
	ErrNoDatabaseName = pgx.ErrNoDatabaseName
	ErrNoSchema       = pgx.ErrNoSchema
)

// Deprecated: use [pgx.Config].
type Config = pgx.Config

// Deprecated: use [pgx.Postgres].
type Postgres = pgx.Postgres

// Deprecated: use [pgx.WithInstance].
func WithInstance(instance *sql.DB, config *Config) (database.Driver, error) {
	return pgx.WithInstance(instance, config)
}

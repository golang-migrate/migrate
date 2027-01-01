# pgx

This package is for [pgx/v5](https://pkg.go.dev/github.com/jackc/pgx/v5). A backend for the older [pgx/v4](https://pkg.go.dev/github.com/jackc/pgx/v4). is [also available](..).

`pgx5://user:password@host:port/dbname?query`

| URL Query  | WithInstance Config | Description |
|------------|---------------------|-------------|
| `x-migrations-table` | `MigrationsTable` | Name of the migrations table |
| `x-migrations-table-quoted` | `MigrationsTableQuoted` | By default, migrate quotes the migration table for SQL injection safety reasons. This option disable quoting and naively checks that you have quoted the migration table name. e.g. `"my_schema"."schema_migrations"` |
| `x-statement-timeout` | `StatementTimeout` | Abort any statement that takes more than the specified number of milliseconds |
| `x-multi-statement` | `MultiStatementEnabled` | Enable multi-statement execution (default: false) |
| `x-multi-statement-max-size` | `MultiStatementMaxSize` | Maximum size of single statement in bytes (default: 10MB) |
| `x-atomic-step` | `AtomicStep` | Run each marked migration file and its version write in one transaction (default: false). See [Atomic step](#atomic-step) |
| `dbname` | `DatabaseName` | The name of the database to connect to |
| `search_path` | | This variable specifies the order in which schemas are searched when an object is referenced by a simple name with no schema specified. |
| `user` | | The user to sign in as |
| `password` | | The user's password |
| `host` | | The host to connect to. Values that start with / are for unix domain sockets. (default is localhost) |
| `port` | | The port to bind to. (default is 5432) |
| `fallback_application_name` | | An application_name to fall back to if one isn't provided. |
| `connect_timeout` | | Maximum wait for connection, in seconds. Zero or not specified means wait indefinitely. |
| `sslcert` | | Cert file location. The file must contain PEM encoded data. |
| `sslkey` | | Key file location. The file must contain PEM encoded data. |
| `sslrootcert` | | The location of the root certificate file. The file must contain PEM encoded data. |
| `sslmode` | | Whether or not to use SSL (disable\|require\|verify-ca\|verify-full) |


## Upgrading from v1

1. Write down the current migration version from schema_migrations
1. `DROP TABLE schema_migrations`
2. Wrap your existing migrations in transactions ([BEGIN/COMMIT](https://www.postgresql.org/docs/current/static/transaction-iso.html)) if you use multiple statements within one migration.
3. Download and install the latest migrate version.
4. Force the current migration version with `migrate force <current_version>`.

## Multi-statement mode

In PostgreSQL running multiple SQL statements in one `Exec` executes them inside a transaction. Sometimes this
behavior is not desirable because some statements can be only run outside of transaction (e.g.
`CREATE INDEX CONCURRENTLY`). If you want to use `CREATE INDEX CONCURRENTLY` without activating multi-statement mode
you have to put such statements in a separate migration files.

## Atomic step

By default, migrate writes the version as dirty, runs the migration, and then writes the version as clean. A migration
that fails, or a process that stops in between, leaves the database dirty.

With `x-atomic-step=true`, a migration file can opt in to one transaction for all three steps. Put this comment alone on
a line before the first statement:

```sql
-- migrate:atomic-step
CREATE TABLE users (id bigint PRIMARY KEY);
ALTER TABLE accounts ADD COLUMN user_id bigint REFERENCES users (id);
```

If a marked migration fails, PostgreSQL rolls back its changes and the version stays clean at the previous migration.
Files without the marker run as before.

* A marked file must not contain transaction control at the top level (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`,
  `PREPARE TRANSACTION` and so on). migrate refuses such a file before it runs. `BEGIN ... END` inside a `DO` block or a
  function body is fine.
* Statements that cannot run in a transaction, such as `CREATE INDEX CONCURRENTLY`, need a file without the marker.
* `standard_conforming_strings` must be `on`, which is the PostgreSQL default.
* `x-atomic-step` cannot be combined with `x-multi-statement`.
* For marked files the database role also needs the `DELETE` privilege on the migrations table.
* While the option is on, the dirty version of any file is written after the file has been read.
* migrate only logs an error from the migration source while it reads a file. The driver then sees a shorter or empty
  file, with or without this option, and records the version as clean if that part succeeds.
* A marked file can be at most 64 MiB.

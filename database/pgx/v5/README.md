# pgx (deprecated)

This package is deprecated. [`database/pgx`](..) is now built on [pgx/v5](https://pkg.go.dev/github.com/jackc/pgx/v5),
supports everything this package did plus `x-lock-strategy` / `x-lock-table`, and still accepts the `pgx5://` scheme.

Replace the import of `github.com/golang-migrate/migrate/v4/database/pgx/v5` with
`github.com/golang-migrate/migrate/v4/database/pgx`. Existing code keeps compiling in the meantime: this package's
identifiers are aliases of the ones in `database/pgx`.

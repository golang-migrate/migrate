# RisingWave

`risingwave://user:password@host:port/dbname?query` (`rw://` works too)

| URL Query  | WithInstance Config | Description |
|------------|---------------------|-------------|
| `x-migrations-table` | `MigrationsTable` | Name of the migrations table (default: `schema_migrations`) |
| `dbname` | `DatabaseName` | The name of the database to connect to, taken from the URL path. When empty, `WithInstance` uses `CURRENT_DATABASE()` |
| `user` | | The user to sign in as |
| `password` | | The user's password |
| `host` | | The host to connect to |
| `port` | | The port to connect to. RisingWave listens on 4566 by default |
| `sslmode` | | Whether or not to use SSL (disable\|require\|verify-ca\|verify-full) |

RisingWave has no advisory locks. `Lock` and `Unlock` only guard against concurrent use of the same driver
instance within one process. <br>
Migrations should <u>**NOT**</u> be run against the same database from several processes at once.

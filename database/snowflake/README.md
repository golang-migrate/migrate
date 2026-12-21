# Snowflake

`snowflake://user:password@accountname/schema/dbname?query`

| URL Query  | WithInstance Config | Description |
|------------|---------------------|-------------|
| `x-migrations-table` | `MigrationsTable` | Name of the migrations table |

Snowflake is PostgreSQL compatible but has some specific features (or lack thereof) that require slightly different behavior.

## Status
This driver is not officially supported as there are no tests for it.

## Environment variables

These are read by the [gosnowflake](https://github.com/snowflakedb/gosnowflake) driver:

| Variable | Description |
|----------|-------------|
| `SF_DISABLE_OCSP_CHECKS` | Set to `true` to turn off OCSP certificate revocation checks. When you connect with a `snowflake://` URL they are on (fail-open) by default. With `WithInstance`, the connection's own settings apply: gosnowflake v2 leaves the checks off unless the DSN sets `ocspFailOpen=true` (or `Config.OCSPFailOpen = sf.OCSPFailOpenTrue`), or `SF_DISABLE_OCSP_CHECKS=false` is set. |
| `SF_DISABLE_MINICORE` | Set to `true` to stop the driver from writing a native helper library to the temp directory and loading it. On Windows (amd64, arm64) it is loaded even without cgo, including in release binaries. On Linux and macOS it is only loaded in builds with cgo enabled. |
| `SNOWFLAKE_DISABLE_PLATFORM_DETECTION` | Set to `true` to stop the driver from probing cloud metadata endpoints at login to report the platform in its telemetry. |

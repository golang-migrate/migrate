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
| `SF_DISABLE_OCSP_CHECKS` | Set to `true` to turn off OCSP certificate revocation checks. They are on (fail-open) by default. |
| `SF_DISABLE_MINICORE` | Set to `true` to stop the driver from writing a native helper library to the temp directory and loading it. Only builds with cgo enabled load it; release binaries are built without cgo. |
| `SNOWFLAKE_DISABLE_PLATFORM_DETECTION` | Set to `true` to stop the driver from probing cloud metadata endpoints at login to report the platform in its telemetry. |

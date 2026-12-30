package risingwave

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	dt "github.com/golang-migrate/migrate/v4/database/testing"
	"github.com/golang-migrate/migrate/v4/dktesting"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/stretchr/testify/assert"
)

const (
	defaultPort = 4566
	// schemaRegistryPort must match the port in examples/migrations/007_create_connection.up.sql
	schemaRegistryPort = "18081"
)

var (
	opts = dktesting.Options{
		ExposedPorts: []uint16{defaultPort},
		PortRequired: true,
		Env: map[string]string{
			"ENABLE_TELEMETRY": "false",
			// required by CREATE SECRET with the meta backend, any 16 byte hex key works
			"RW_SECRET_STORE_PRIVATE_KEY_HEX": "0123456789abcdef0123456789abcdef",
		},
		// lets the container reach the fake schema registry started by the test on the Docker host
		ExtraHosts:  []string{"host.docker.internal:host-gateway"},
		Timeout:     5 * time.Minute,
		PullTimeout: 5 * time.Minute,
		ReadyFunc:   isReady,
	}

	specs = []dktesting.ContainerSpec{
		{
			ImageName: "risingwavelabs/risingwave:v2.8.0", Options: opts,
		},
		{
			ImageName: "risingwavelabs/risingwave:v3.1.0", Options: opts,
		},
	}
)

func rwConnString(host, port string, options ...string) string {
	options = append(options, "sslmode=disable")
	return fmt.Sprintf("postgres://root@%s:%s/dev?%s", host, port, strings.Join(options, "&"))

}

func isReady(ctx context.Context, c dktesting.ContainerInfo) bool {
	ip, port, err := c.Port(defaultPort)
	if err != nil {
		return false
	}
	db, err := sql.Open("postgres", rwConnString(ip, port))
	if err != nil {
		return false
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Println("close error:", err)
		}
	}()
	if err = db.PingContext(ctx); err != nil {
		switch err {
		case sqldriver.ErrBadConn, io.EOF:
			return false
		default:
			fmt.Println(err)
		}
		return false
	}

	return true
}

func Test(t *testing.T) {
	t.Run("test", test)
	t.Run("testMigrate", testMigrate)
	t.Run("testBuildShowQuery", testBuildShowQuery)
	t.Run("testBuildDropQuery", testBuildDropQuery)

	t.Cleanup(func() {
		for _, spec := range specs {
			t.Log("Cleaning up ", spec.ImageName)
			if err := spec.Cleanup(); err != nil {
				t.Error("Error removing ", spec.ImageName, "error:", err)
			}
		}
	})
}

func test(t *testing.T) {
	dktesting.ParallelTest(t, specs, func(t *testing.T, c dktesting.ContainerInfo) {
		ip, port, err := c.Port(defaultPort)
		if err != nil {
			t.Fatal(err)
		}
		connStr := rwConnString(ip, port)
		rw := &RisingWave{}
		d, err := rw.Open(connStr)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Error(err)
			}
		}()
		dt.Test(t, d, []byte("SELECT 1"))
	})
}

// startFakeSchemaRegistry serves the only endpoint RisingWave calls when creating a schema_registry
// connection, so the connection can be tested without running a schema registry
func startFakeSchemaRegistry(t *testing.T) {
	// listen on all interfaces, on Linux the container reaches the host through the docker bridge
	l, err := net.Listen("tcp", "0.0.0.0:"+schemaRegistryPort)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/config" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"compatibilityLevel":"BACKWARD"}`))
	}))
	if err := srv.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)
}

var allObjectTypes = []ObjectType{
	ObjectTypeConnection,
	ObjectTypeFunction,
	ObjectTypeMaterializedView,
	ObjectTypeSecret,
	ObjectTypeSink,
	ObjectTypeSource,
	ObjectTypeTable,
	ObjectTypeView,
}

// assertDropped ensures that no objects are left in the schema. runs after Drop
func assertDropped(t *testing.T, connStr, schema string) {
	t.Helper()
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()

	rw := &RisingWave{config: &Config{SchemaName: schema}}
	for _, ot := range allObjectTypes {
		q := rw.buildShowQuery(ot)
		rows, err := db.QueryContext(context.Background(), q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		dest := make([]any, len(cols))
		for i := range dest {
			dest[i] = new(sql.NullString)
		}
		var remaining []string
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			remaining = append(remaining, dest[0].(*sql.NullString).String)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
		assert.Empty(t, remaining, "objects remaining after Drop: %s", q)
	}
}

func testMigrate(t *testing.T) {
	startFakeSchemaRegistry(t)
	dktesting.ParallelTest(t, specs, func(t *testing.T, c dktesting.ContainerInfo) {
		ip, port, err := c.Port(defaultPort)
		if err != nil {
			t.Fatal(err)
		}

		connStr := rwConnString(ip, port)
		rw := &RisingWave{}
		d, err := rw.Open(connStr)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Error(err)
			}
		}()
		m, err := migrate.NewWithDatabaseInstance("file://./examples/migrations", "risingwave", d)
		if err != nil {
			t.Fatal(err)
		}
		dt.TestMigrate(t, m)
		assertDropped(t, connStr, "public")
	})
}

func testBuildShowQuery(t *testing.T) {
	rw := &RisingWave{
		config: &Config{
			SchemaName:      "public",
			MigrationsTable: DefaultMigrationsTable,
		},
	}

	t.Run("show connections", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeConnection)
		assert.Equal(t, "SHOW CONNECTIONS FROM \"public\"", q)
	})

	t.Run("show functions", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeFunction)
		assert.Equal(t, "SHOW FUNCTIONS FROM \"public\"", q)
	})

	t.Run("show materialized views", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeMaterializedView)
		assert.Equal(t, "SHOW MATERIALIZED VIEWS FROM \"public\"", q)
	})

	t.Run("show secrets", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeSecret)
		assert.Equal(t, "SHOW SECRETS FROM \"public\"", q)
	})

	t.Run("show sinks", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeSink)
		assert.Equal(t, "SHOW SINKS FROM \"public\"", q)
	})

	t.Run("show source", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeSource)
		assert.Equal(t, "SHOW SOURCES FROM \"public\"", q)
	})

	t.Run("show table", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeTable)
		assert.Equal(t, "SHOW TABLES FROM \"public\"", q)
	})

	t.Run("show views", func(t *testing.T) {
		q := rw.buildShowQuery(ObjectTypeView)
		assert.Equal(t, "SHOW VIEWS FROM \"public\"", q)
	})
}

func testBuildDropQuery(t *testing.T) {
	rw := &RisingWave{
		config: &Config{
			SchemaName:      "public",
			MigrationsTable: DefaultMigrationsTable,
		},
	}

	// names are passed through as returned by SHOW, schema qualified and already quoted
	name := `"schema"."some""object"`
	o := dbObject{Name: name}

	t.Run("drop connection", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeConnection, o)
		assert.Equal(t, "DROP CONNECTION IF EXISTS "+name, q)
	})

	t.Run("drop function", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeFunction, dbObject{Name: name, Args: "integer, character varying, integer[]"})
		assert.Equal(t, "DROP FUNCTION IF EXISTS "+name+"(integer, character varying, integer[]) CASCADE", q)
	})

	t.Run("drop function without arguments", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeFunction, o)
		assert.Equal(t, "DROP FUNCTION IF EXISTS "+name+"() CASCADE", q)
	})

	t.Run("drop materialized view", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeMaterializedView, o)
		assert.Equal(t, "DROP MATERIALIZED VIEW IF EXISTS "+name+" CASCADE", q)
	})

	t.Run("drop secret", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeSecret, o)
		assert.Equal(t, "DROP SECRET "+name, q)
	})

	t.Run("drop sink", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeSink, o)
		assert.Equal(t, "DROP SINK IF EXISTS "+name+" CASCADE", q)
	})

	t.Run("drop source", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeSource, o)
		assert.Equal(t, "DROP SOURCE IF EXISTS "+name+" CASCADE", q)
	})

	t.Run("drop table", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeTable, o)
		assert.Equal(t, "DROP TABLE IF EXISTS "+name+" CASCADE", q)
	})

	t.Run("drop view", func(t *testing.T) {
		q := rw.buildDropQuery(ObjectTypeView, o)
		assert.Equal(t, "DROP VIEW IF EXISTS "+name+" CASCADE", q)
	})
}

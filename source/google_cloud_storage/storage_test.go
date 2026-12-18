package googlecloudstorage

import (
	"io"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/golang-migrate/migrate/v4/source"
	st "github.com/golang-migrate/migrate/v4/source/testing"
)

func Test(t *testing.T) {
	server := fakestorage.NewServer([]fakestorage.Object{
		{BucketName: "some-bucket", Name: "staging/migrations/1_foobar.up.sql", Content: []byte("1 up")},
		{BucketName: "some-bucket", Name: "staging/migrations/1_foobar.down.sql", Content: []byte("1 down")},
		{BucketName: "some-bucket", Name: "prod/migrations/1_foobar.up.sql", Content: []byte("1 up")},
		{BucketName: "some-bucket", Name: "prod/migrations/1_foobar.down.sql", Content: []byte("1 down")},
		{BucketName: "some-bucket", Name: "prod/migrations/3_foobar.up.sql", Content: []byte("3 up")},
		{BucketName: "some-bucket", Name: "prod/migrations/4_foobar.up.sql", Content: []byte("4 up")},
		{BucketName: "some-bucket", Name: "prod/migrations/4_foobar.down.sql", Content: []byte("4 down")},
		{BucketName: "some-bucket", Name: "prod/migrations/5_foobar.down.sql", Content: []byte("5 down")},
		{BucketName: "some-bucket", Name: "prod/migrations/7_foobar.up.sql", Content: []byte("7 up")},
		{BucketName: "some-bucket", Name: "prod/migrations/7_foobar.down.sql", Content: []byte("7 down")},
		{BucketName: "some-bucket", Name: "prod/migrations/not-a-migration.txt"},
		{BucketName: "some-bucket", Name: "prod/migrations/0-random-stuff/whatever.txt"},
	})
	defer server.Stop()
	driver := gcs{
		bucket:     server.Client().Bucket("some-bucket"),
		prefix:     "prod/migrations/",
		migrations: source.NewMigrations(),
	}
	err := driver.loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	st.Test(t, &driver)
}

func TestOpenBucketRoot(t *testing.T) {
	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{
		Scheme:     "http",
		PublicHost: "127.0.0.1",
		InitialObjects: []fakestorage.Object{
			{BucketName: "some-bucket", Name: "1_root.up.sql", Content: []byte("root up")},
			{BucketName: "some-bucket", Name: "1_root.down.sql", Content: []byte("root down")},
			{BucketName: "some-bucket", Name: "nested/2_nested.up.sql", Content: []byte("nested up")},
			{BucketName: "some-bucket", Name: "nested/2_nested.down.sql", Content: []byte("nested down")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	t.Setenv("STORAGE_EMULATOR_HOST", server.URL())
	for _, tc := range []struct {
		url        string
		version    uint
		identifier string
	}{
		{"gcs://some-bucket", 1, "root"},
		{"gcs://some-bucket/", 1, "root"},
		{"gcs://some-bucket/nested", 2, "nested"},
		{"gcs://some-bucket/nested/", 2, "nested"},
	} {
		t.Run(tc.url, func(t *testing.T) {
			d, err := source.Open(tc.url)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := d.Close(); err != nil {
					t.Error(err)
				}
			}()
			first, err := d.First()
			if err != nil {
				t.Fatal(err)
			}
			if first != tc.version {
				t.Fatalf("First() = %d, want %d", first, tc.version)
			}
			if _, err := d.Next(first); err == nil {
				t.Fatal("unexpected migration outside requested prefix")
			}
			for _, direction := range []struct {
				name string
				read func(uint) (io.ReadCloser, string, error)
			}{
				{"up", d.ReadUp}, {"down", d.ReadDown},
			} {
				r, id, err := direction.read(first)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(r)
				closeErr := r.Close()
				if err != nil {
					t.Fatal(err)
				}
				if closeErr != nil {
					t.Fatal(closeErr)
				}
				if id != tc.identifier || string(body) != tc.identifier+" "+direction.name {
					t.Fatalf("Read%s() = %q, %q", direction.name, id, body)
				}
			}
		})
	}
}

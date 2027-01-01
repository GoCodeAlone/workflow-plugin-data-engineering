package timeseries

import (
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// TestTimescaleLibpqConfigWire checks the actual parser used by the pgx
// database/sql driver, without contacting a database.
func TestTimescaleLibpqConfigWire(t *testing.T) {
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(strings.ToUpper(key), "PG") {
			t.Setenv(key, "")
		}
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	const dsn = "postgres://fixture:unit+secret%2B%20%25@127.0.0.1:5432/metrics?sslmode=require&application_name=timescale+fixture%20name&connect_timeout=3"
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("synthetic TimescaleDB DSN rejected")
	}
	if cfg.Host != "127.0.0.1" || cfg.Port != 5432 || cfg.User != "fixture" || cfg.Database != "metrics" {
		t.Fatal("TimescaleDB connection identity changed")
	}
	if cfg.Password != "unit+secret+ %" || cfg.RuntimeParams["application_name"] != "timescale+fixture name" {
		t.Fatal("PostgreSQL URI literal plus or percent decoding changed")
	}
	if cfg.TLSConfig == nil || len(cfg.Fallbacks) != 0 || cfg.ConnectTimeout.Seconds() != 3 {
		t.Fatal("required TLS or timeout changed")
	}
}

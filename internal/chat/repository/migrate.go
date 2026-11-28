package repository

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/gocql/gocql"

	"github.com/megachat/megachat/internal/common/infra"
)

//go:embed migrations/*.cql
var migrationFiles embed.FS

// Migrate is a development bootstrap. Production keyspaces must be provisioned
// with the desired replication strategy before running the migration command.
func Migrate(addrs []string, keyspace string) error {
	if !regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,47}$`).MatchString(keyspace) {
		return fmt.Errorf("invalid keyspace")
	}
	hosts, port := infra.ParseScyllaHosts(addrs)
	cluster := gocql.NewCluster(hosts...)
	cluster.Port = port
	cluster.Timeout = 10 * time.Second
	cluster.ConnectTimeout = 10 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer db.Close()
	if err = db.Query(fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class':'SimpleStrategy','replication_factor':1}", keyspace)).Exec(); err != nil {
		return err
	}
	cluster.Keyspace = keyspace
	ks, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer ks.Close()
	return ApplyMigrations(ks)
}

func ApplyMigrations(db *gocql.Session) error {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	if err := db.Query(`CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, checksum text, applied_at timestamp)`).WithContext(ctx).Exec(); err != nil {
		return err
	}
	if err := db.Query(`CREATE TABLE IF NOT EXISTS schema_migration_lock (id text PRIMARY KEY, owner text)`).WithContext(ctx).Exec(); err != nil {
		return err
	}
	owner := fmt.Sprint(time.Now().UnixNano())
	for {
		ok, err := db.Query(`INSERT INTO schema_migration_lock (id,owner) VALUES ('migration',?) IF NOT EXISTS USING TTL 300`, owner).WithContext(ctx).MapScanCAS(map[string]interface{}{})
		if err != nil {
			return err
		}
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	defer func() {
		_, _ = db.Query(`DELETE FROM schema_migration_lock WHERE id='migration' IF owner=?`, owner).MapScanCAS(map[string]interface{}{})
	}()
	files, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return err
	}
	for _, f := range files {
		data, err := migrationFiles.ReadFile("migrations/" + f.Name())
		if err != nil {
			return err
		}
		checksum := fmt.Sprintf("%x", sha256.Sum256(data))
		var existing string
		err = db.Query(`SELECT checksum FROM schema_migrations WHERE version=?`, f.Name()).WithContext(ctx).Scan(&existing)
		if err == nil {
			if existing != checksum {
				return fmt.Errorf("migration %s checksum changed", f.Name())
			}
			continue
		}
		if err != gocql.ErrNotFound {
			return err
		}
		for _, stmt := range strings.Split(string(data), ";") {
			if strings.TrimSpace(stmt) == "" {
				continue
			}
			if err = db.Query(stmt).WithContext(ctx).Exec(); err != nil {
				return fmt.Errorf("migration %s: %w", f.Name(), err)
			}
		}
		if err = db.Query(`INSERT INTO schema_migrations (version,checksum,applied_at) VALUES (?,?,?)`, f.Name(), checksum, time.Now()).WithContext(ctx).Exec(); err != nil {
			return err
		}
	}

	return validateSchema(db)
}

// CREATE IF NOT EXISTS cannot repair the incompatible schema from the old shell
// script. Refuse startup rather than silently claiming that migration succeeded.
func validateSchema(db *gocql.Session) error {
	for table, columns := range map[string]map[string]string{
		"rooms":      {"room_id": "text", "name": "text", "created_by": "text"},
		"user_rooms": {"user_id": "text", "room_id": "text", "unread_count": "int"},
	} {
		for column, want := range columns {
			var got string
			err := db.Query(`SELECT type FROM system_schema.columns WHERE keyspace_name=? AND table_name=? AND column_name=?`, db.Query("").Keyspace(), table, column).Scan(&got)
			if err != nil || got != want {
				return fmt.Errorf("incompatible schema %s.%s: expected %s; export and migrate legacy data before startup", table, column, want)
			}
		}
	}

	return nil
}

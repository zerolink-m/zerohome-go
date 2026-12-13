package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestPersonalizationTileKeys(t *testing.T) {
	for _, key := range []string{"cam:", "cams:1", "switch:1", "cam:0", "cam:01", "cam:+1", "cam:-1", "cam:1.0", "cam:١", "cam:2147483648", "cam:1:2", "cam: 1"} {
		if _, ok := personalizationTileID("cam:", key); ok {
			t.Errorf("unexpectedly accepted %q", key)
		}
	}
	for key, want := range map[string]int64{"cam:1": 1, "cam:2147483647": 2147483647} {
		if id, ok := personalizationTileID("cam:", key); !ok || id != want {
			t.Errorf("%q parsed as %d, %t", key, id, ok)
		}
	}
}

// Only run against a purpose-built socket-only mysqld in a temporary directory.
// A fresh schema is needed because MySQL cannot reuse a temporary table within
// a visibility query that references the same table in multiple branches.
func TestPersonalizationMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_PERSONALIZATION_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("set ZEROHOME_PERSONALIZATION_TEST_MYSQL_SOCKET for disposable MySQL")
	}
	if filepath.Dir(filepath.Dir(socket)) != "/tmp" || !strings.HasPrefix(filepath.Base(filepath.Dir(socket)), "zerohome-personalization-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-personalization-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var skipNetworking int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking`).Scan(&skipNetworking); err != nil || skipNetworking != 1 {
		t.Fatalf("requires a socket-only server: skip_networking=%d, error=%v", skipNetworking, err)
	}
	id := make([]byte, 12)
	if _, err := rand.Read(id); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_personalization_test_" + hex.EncodeToString(id)
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Error(err)
		}
	}()
	cfg.DBName = schema
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL)`,
		`CREATE TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, external_id VARCHAR(255), resource_type VARCHAR(16), available SMALLINT, capabilities JSON)`,
		`CREATE TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), email VARCHAR(255), recipient_id INT)`,
		`CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL, connection_resource_id INT)`,
		`CREATE TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL, control_protocol VARCHAR(32), added_by VARCHAR(16), connection_id INT, external_id VARCHAR(255), parent INT, is_main INT)`,
		`CREATE TABLE favorites (id INT PRIMARY KEY AUTO_INCREMENT, user_id INT NOT NULL, device_type VARCHAR(16) NOT NULL, device_id INT NOT NULL, position INT NOT NULL, added_at BIGINT NOT NULL,
			FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE, UNIQUE(user_id, device_type, device_id), CHECK(device_type IN ('cams','switches')))`,
		`CREATE TABLE user_tile_layout (user_id INT, area VARCHAR(16), tile_key VARCHAR(32), position INT NOT NULL,
			PRIMARY KEY(user_id, area, tile_key), FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE, CHECK(area IN ('home','cams','switches','connections')))`,
		`INSERT INTO users VALUES (1,'owner@example.test'),(2,'guest@example.test'),(3,'admin@example.test')`,
		`INSERT INTO connections VALUES (10,1,1),(11,1,0),(12,2,0),(13,1,1),(14,1,1)`,
		`INSERT INTO connection_resources VALUES (1,10,'cam','camera',1,NULL),(2,10,'offline','camera',0,NULL),
			(3,10,'door','skud',1,'{"open": true}'),(4,10,'bad','skud',1,'{"open": false}')`,
		`INSERT INTO cams VALUES (26,1,1,1),(27,1,1,NULL),(28,1,1,2),(29,2,0,NULL),(30,1,0,NULL),(31,1,1,NULL),(32,1,1,NULL)`,
		`INSERT INTO switches VALUES (41,1,1,'ufanet-smart-home','auto',10,'door',39,0),
			(42,1,1,'ufanet-smart-home','auto',10,'bad',NULL,1),(43,1,1,'tuya','user',10,NULL,NULL,1),
			(44,1,1,'tuya','auto',11,NULL,NULL,1),(45,1,1,'tuya','auto',13,NULL,NULL,1)`,
		`INSERT INTO invitations VALUES ('connections',10,'accepted','changed@example.test',2),('connections',11,'accepted','guest@example.test',2),
			('connections',13,'pending','guest@example.test',2),('connections',14,'accepted','guest@example.test',NULL),
			('cams',27,'accepted','Guest@example.test',NULL),('cams',30,'accepted','guest@example.test',2),
			('cams',31,'pending','guest@example.test',2),('cams',32,'accepted','changed@example.test',2)`,
	} {
		exec(stmt)
	}
	s := Store{DB: db}
	guest, owner, admin := Principal{UserID: 2, Role: "user"}, Principal{UserID: 1, Role: "user"}, Principal{UserID: 3, Role: "admin"}
	for _, tc := range []struct {
		p    Principal
		kind string
		id   int64
	}{
		{guest, "cams", 28}, {guest, "cams", 30}, {guest, "cams", 31}, {guest, "cams", 32},
		{guest, "switches", 42}, {guest, "switches", 43}, {guest, "switches", 44}, {guest, "switches", 45},
		{admin, "cams", 28}, {admin, "switches", 42},
	} {
		if _, _, err := s.AddFavorite(ctx, tc.p, tc.kind, tc.id, 100); !errors.Is(err, ErrFavoriteDeviceUnavailable) {
			t.Fatalf("%s favorite %s:%d: %v", tc.p.Role, tc.kind, tc.id, err)
		}
	}
	if _, _, err := s.AddFavorite(ctx, Principal{UserID: 4, Role: "admin"}, "cams", 26, 100); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("missing user: %v", err)
	}
	add := func(p Principal, kind string, id int64, position int) Favorite {
		t.Helper()
		f, created, err := s.AddFavorite(ctx, p, kind, id, 100)
		if err != nil || !created || f.Position != position || f.AddedAt != 100 {
			t.Fatalf("add %s:%d got %+v, %t, %v", kind, id, f, created, err)
		}
		return f
	}
	shared := add(guest, "cams", 26, 1)
	direct := add(guest, "cams", 27, 2)
	channel := add(guest, "switches", 41, 3)
	own := add(guest, "cams", 29, 4)
	other := add(owner, "cams", 27, 1)
	add(admin, "cams", 30, 1)
	if f, created, err := s.AddFavorite(ctx, guest, "cams", 26, 200); err != nil || created || f != shared {
		t.Fatalf("duplicate add got %+v, %t, %v", f, created, err)
	}
	if err := s.DeleteFavorite(ctx, guest, other.ID); !errors.Is(err, ErrFavoriteNotFound) {
		t.Fatalf("foreign delete: %v", err)
	}
	if _, err := s.OrderFavorites(ctx, admin, []int64{shared.ID}); !errors.Is(err, ErrFavoriteOrderUnavailable) {
		t.Fatalf("admin used foreign preference: %v", err)
	}
	put := func(p Principal, area string, keys ...string) {
		t.Helper()
		if err := s.PutTileLayout(ctx, p, area, keys); err != nil {
			t.Fatalf("put %s %v: %v", area, keys, err)
		}
	}
	put(guest, "home", "switches", "cams")
	put(guest, "cams", "cam:26", "cam:27", "cam:29")
	put(guest, "switches", "switch:41")
	put(guest, "connections", "connection:10", "connection:12")
	put(owner, "cams", "cam:27")
	put(admin, "connections", "connection:11")
	for _, key := range []string{"connection:11", "connection:13", "connection:14", "cam:26", "connection:010"} {
		if err := s.PutTileLayout(ctx, guest, "connections", []string{"connection:12", key}); !errors.Is(err, ErrTileUnavailable) {
			t.Fatalf("accepted inaccessible connection tile %q: %v", key, err)
		}
	}
	layout := func(p Principal, want TileLayout) {
		t.Helper()
		got, err := s.GetTileLayout(ctx, p)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("layout: got %+v, %v; want %+v", got, err, want)
		}
	}
	empty := []string{}
	layout(guest, TileLayout{[]string{"switches", "cams"}, []string{"cam:26", "cam:27", "cam:29"}, []string{"switch:41"}, []string{"connection:10", "connection:12"}})
	layout(owner, TileLayout{empty, []string{"cam:27"}, empty, empty})

	exec(`UPDATE invitations SET status = 'pending' WHERE device_type = 'connections' AND device_id = 10`)
	if _, _, err := s.AddFavorite(ctx, guest, "cams", 26, 200); !errors.Is(err, ErrFavoriteDeviceUnavailable) {
		t.Fatalf("revoked duplicate add: %v", err)
	}
	if _, err := s.OrderFavorites(ctx, guest, []int64{own.ID, shared.ID}); !errors.Is(err, ErrFavoriteOrderUnavailable) {
		t.Fatalf("ordered hidden item: %v", err)
	}
	listed, err := s.ListFavorites(ctx, guest)
	if err != nil || !reflect.DeepEqual(listed, []Favorite{direct, own}) {
		t.Fatalf("list after revoke: %+v, %v", listed, err)
	}
	ordered, err := s.OrderFavorites(ctx, guest, []int64{own.ID})
	own.Position, direct.Position = 1, 3
	if err != nil || !reflect.DeepEqual(ordered, []Favorite{own, direct}) {
		t.Fatalf("reorder after revoke: %+v, %v", ordered, err)
	}
	if err := s.DeleteFavorite(ctx, guest, channel.ID); err != nil {
		t.Fatalf("cannot remove own hidden favorite: %v", err)
	}
	layout(guest, TileLayout{[]string{"switches", "cams"}, []string{"cam:27", "cam:29"}, empty, []string{"connection:12"}})
	put(guest, "cams", "cam:29") // Retains hidden cam:26 at position 1 and removes visible cam:27.
	put(guest, "switches")       // A reset must remove the hidden switch tile too.
	exec(`UPDATE invitations SET status = 'accepted' WHERE device_type = 'connections' AND device_id = 10`)
	layout(guest, TileLayout{[]string{"switches", "cams"}, []string{"cam:26", "cam:29"}, empty, []string{"connection:10", "connection:12"}})
	listed, err = s.ListFavorites(ctx, guest)
	shared.Position = 2
	if err != nil || !reflect.DeepEqual(listed, []Favorite{own, shared, direct}) {
		t.Fatalf("list after restored grant: %+v, %v", listed, err)
	}

	t.Run("serialize appends", func(t *testing.T) {
		type result struct {
			favorite Favorite
			created  bool
			err      error
		}
		start := make(chan struct{})
		results := make(chan result, 4)
		for _, device := range []int64{26, 28, 26, 30} {
			// Use the owner; 28 stays unavailable, 26 and 30 append concurrently.
			go func() {
				<-start
				f, created, err := s.AddFavorite(ctx, owner, "cams", device, 200)
				results <- result{f, created, err}
			}()
		}
		close(start)
		creates, unavailable := 0, 0
		var duplicatedID int64
		for range 4 {
			r := <-results
			if errors.Is(r.err, ErrFavoriteDeviceUnavailable) {
				unavailable++
				continue
			}
			if r.err != nil {
				t.Fatal(r.err)
			}
			if r.created {
				creates++
			}
			if r.favorite.DeviceID == 26 {
				if duplicatedID != 0 && duplicatedID != r.favorite.ID {
					t.Fatal("concurrent duplicate created two favorites")
				}
				duplicatedID = r.favorite.ID
			}
		}
		listed, err := s.ListFavorites(ctx, owner)
		if creates != 2 || unavailable != 1 || err != nil || len(listed) != 3 || listed[1].Position != 2 || listed[2].Position != 3 {
			t.Fatalf("concurrent result: creates=%d unavailable=%d list=%+v err=%v", creates, unavailable, listed, err)
		}
	})
}

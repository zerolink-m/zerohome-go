package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestInvitationBulkCreateMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_INVITATION_WRITE_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("set ZEROHOME_INVITATION_WRITE_TEST_MYSQL_SOCKET for disposable MySQL")
	}
	if filepath.Dir(filepath.Dir(socket)) != "/tmp" || !strings.HasPrefix(filepath.Base(filepath.Dir(socket)), "zerohome-invitation-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-invitation-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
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
	key := make([]byte, 12)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_invitation_test_" + hex.EncodeToString(key)
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` COLLATE utf8mb4_0900_ai_ci`); err != nil {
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
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL UNIQUE, role ENUM('user','admin') NOT NULL)`,
		`CREATE TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TABLE connection_resources (id INT PRIMARY KEY, connection_id INT NOT NULL, resource_type VARCHAR(16) NOT NULL, available SMALLINT NOT NULL)`,
		`CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, connection_resource_id INT)`,
		`CREATE TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, added_by VARCHAR(16) NOT NULL, connection_id INT)`,
		`CREATE TABLE invitations (id INT PRIMARY KEY AUTO_INCREMENT, device_type ENUM('cams','switches','connections') NOT NULL, device_id INT NOT NULL,
			email VARCHAR(255) NOT NULL, recipient_id INT, invited_by INT NOT NULL, status ENUM('pending','accepted') NOT NULL, invited_at BIGINT NOT NULL,
			responded_at BIGINT, UNIQUE(device_type,device_id,email), UNIQUE(device_type,device_id,recipient_id),
			FOREIGN KEY (invited_by) REFERENCES users(id) ON DELETE CASCADE, FOREIGN KEY (recipient_id) REFERENCES users(id) ON DELETE CASCADE)`,
		`INSERT INTO users VALUES (1,'owner@example.com','user'),(2,'guest@example.com','user')`,
		`INSERT INTO connections VALUES (10,1,1),(11,1,1)`,
		`INSERT INTO connection_resources VALUES (1,10,'camera',1),(2,11,'camera',1)`,
		`INSERT INTO cams VALUES (21,1,1),(22,1,2),(23,1,NULL),(24,1,NULL)`,
		`INSERT INTO switches VALUES (30,1,'auto',10)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	s := Store{DB: db}
	owner := Principal{UserID: 1, Role: "user"}
	guest := Principal{UserID: 2, Role: "user"}
	now := time.Unix(100, 0)
	create := func(items []NewInvitation, partial bool) ([]InvitationCreateResult, error) {
		return s.CreateInvitations(ctx, owner, items, partial, now)
	}
	count := func(want int) {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM invitations`).Scan(&n); err != nil || n != want {
			t.Fatalf("count=%d, want %d, error=%v", n, want, err)
		}
	}
	checkAtomicFailure := func(items []NewInvitation, want error, wantCount int) {
		t.Helper()
		if rows, err := create(items, false); !errors.Is(err, want) || rows != nil {
			t.Fatalf("got rows=%+v and error=%v; want no rows and %v", rows, err, want)
		}
		count(wantCount)
	}
	cam := NewInvitation{"cams", 21, "NEW@example.com"}
	camLower := NewInvitation{"cams", 21, "new@example.com"}
	missing := NewInvitation{"cams", 999, "new@example.com"}
	checkAtomicFailure([]NewInvitation{cam, missing}, ErrInvitationWriteDeviceNotFound, 0)
	checkAtomicFailure([]NewInvitation{cam, camLower}, ErrInvitationBulkRepeat, 0)
	// The pair passes all preflight checks and only the second INSERT fails
	// under the DB collation. The first INSERT must be rolled back, too.
	checkAtomicFailure([]NewInvitation{{"cams", 21, "cafe@example.com"}, {"cams", 21, "café@example.com"}}, ErrInvitationBulkInsertInvalid, 0)
	if rows, err := s.CreateInvitations(ctx, guest, []NewInvitation{cam}, false, now); rows != nil || !errors.Is(err, ErrInvitationWriteForbidden) {
		t.Fatalf("non-owner got rows=%+v, error=%v", rows, err)
	}

	switchItem := NewInvitation{"switches", 30, "other@example.com"}
	rows, err := create([]NewInvitation{cam, missing, camLower, switchItem}, true)
	if err != nil || len(rows) != 4 || rows[0].Err != nil || rows[0].Invitation.Email != camLower.Email ||
		!errors.Is(rows[1].Err, ErrInvitationWriteDeviceNotFound) || !errors.Is(rows[2].Err, ErrInvitationBulkPartialRepeat) ||
		rows[3].Err != nil || rows[3].Invitation.DeviceID != switchItem.DeviceID {
		t.Fatalf("unexpected partial result rows=%+v, error=%v", rows, err)
	}
	count(2)
	checkAtomicFailure([]NewInvitation{cam}, ErrInvitationWriteDuplicate, 2)

	connection := NewInvitation{"connections", 10, "guest@example.com"}
	rows, err = create([]NewInvitation{{"switches", 30, "guest@example.com"}, connection}, false)
	if err != nil || len(rows) != 2 || rows[0].Invitation.DeviceType != "switches" || rows[1].Invitation.DeviceType != "connections" {
		t.Fatalf("unexpected atomic order rows=%+v, error=%v", rows, err)
	}
	var recipient sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT recipient_id FROM invitations WHERE id = ?`, rows[1].Invitation.ID).Scan(&recipient); err != nil || !recipient.Valid || recipient.Int64 != guest.UserID {
		t.Fatalf("connection recipient=%+v, error=%v", recipient, err)
	}
	if _, changed, err := s.AcceptInvitation(ctx, guest, rows[1].Invitation.ID, now); err != nil || !changed {
		t.Fatalf("accept changed=%t, error=%v", changed, err)
	}
	checkAtomicFailure([]NewInvitation{{"cams", 21, "guest@example.com"}}, ErrInvitationWriteCovered, 3)

	// Overlap both parent and standalone child locks in opposite input order.
	goNow := make(chan struct{})
	finished := make(chan error, 2)
	for i, ids := range [][4]int64{{21, 22, 23, 24}, {24, 23, 22, 21}} {
		go func(email string, ids [4]int64) {
			<-goNow
			_, err := create([]NewInvitation{{"cams", ids[0], email}, {"cams", ids[1], email}, {"cams", ids[2], email}, {"cams", ids[3], email}}, false)
			finished <- err
		}([]string{"one@example.com", "two@example.com"}[i], ids)
	}
	close(goNow)
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	count(11)
}

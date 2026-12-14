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

func TestInvitationWriteRecipientIdentity(t *testing.T) {
	row := invitationWriteRow{InvitationWrite: InvitationWrite{Email: "Güest@example.com"}}
	if !row.isRecipient(2, "güest@example.com") || row.isRecipient(2, "guest@example.com") {
		t.Fatal("an unbound invitation must match case-insensitively, without accent folding")
	}
	row.recipient = sql.NullInt64{Int64: 2, Valid: true}
	if !row.isRecipient(2, "new@example.com") || row.isRecipient(3, "güest@example.com") {
		t.Fatal("bound invitations must follow the recipient ID, not the email")
	}
}

// Only run against a purpose-built socket-only mysqld in a temporary directory.
func TestInvitationWriteMySQL(t *testing.T) {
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
	id := make([]byte, 12)
	if _, err := rand.Read(id); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_invitation_test_" + hex.EncodeToString(id)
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
	testInvitationWriteMySQL(t, ctx, db)
}

func setupInvitationWriteMySQL(t *testing.T, exec func(string)) {
	t.Helper()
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
		`INSERT INTO users VALUES (1,'owner@example.com','user'),(2,'guest@example.com','user'),(3,'admin@example.com','admin'),(4,'other@example.com','user')`,
		`INSERT INTO connections VALUES (10,1,1),(11,1,1),(12,1,0),(13,1,1),(14,1,1)`,
		`INSERT INTO connection_resources VALUES (1,10,'camera',0),(2,10,'skud',1),(3,11,'camera',1),(4,10,'camera',1),(5,13,'camera',1),(6,14,'camera',1)`,
		`INSERT INTO cams VALUES (21,1,1),(22,1,2),(23,1,3),(24,4,4),(25,1,NULL),(26,1,5),(27,1,6)`,
		`INSERT INTO switches VALUES (31,1,'auto',10),(32,1,'user',10)`,
	} {
		exec(stmt)
	}
}

func testInvitationWriteMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	setupInvitationWriteMySQL(t, exec)
	s := Store{DB: db}
	owner := Principal{UserID: 1, Role: "user"}
	guest := Principal{UserID: 2, Role: "user"}
	admin := Principal{UserID: 3, Role: "admin"}
	other := Principal{UserID: 4, Role: "user"}
	now := time.Unix(100, 0)
	wantErr := func(got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("got error %v, want %v", got, want)
		}
	}
	create := func(p Principal, kind string, id int64, email string) InvitationWrite {
		t.Helper()
		row, err := s.CreateInvitation(ctx, p, NewInvitation{kind, id, email}, now)
		if err != nil {
			t.Fatal(err)
		}
		if row.ID <= 0 || row.Status != "pending" || row.Email != strings.ToLower(email) || row.InvitedBy != p.UserID || row.AddedAt != 100 || row.UpdatedAt != nil {
			t.Fatalf("unexpected created row: %+v", row)
		}
		return row
	}
	assertRow := func(id int64, status string, recipient int64) {
		t.Helper()
		var state string
		var uid sql.NullInt64
		err := db.QueryRowContext(ctx, `SELECT status, recipient_id FROM invitations WHERE id = ?`, id).Scan(&state, &uid)
		if status == "" {
			wantErr(err, sql.ErrNoRows)
		} else if err != nil || state != status || uid.Valid != (recipient != 0) || uid.Int64 != recipient {
			t.Fatalf("invitation %d: got status %q recipient %+v, error %v", id, state, uid, err)
		}
	}
	accept := func(inv InvitationWrite, at, responded int64, wantChanged bool) {
		t.Helper()
		res, changed, err := s.AcceptInvitation(ctx, guest, inv.ID, time.Unix(at, 0))
		if err != nil || changed != wantChanged || res.ID != inv.ID || res.Status != "accepted" || res.UpdatedAt == nil || *res.UpdatedAt != responded {
			t.Fatalf("accept %s %d: row=%+v, changed=%t (want %t), err=%v", inv.DeviceType, inv.ID, res, changed, wantChanged, err)
		}
		assertRow(inv.ID, "accepted", guest.UserID)
	}
	_, err := s.CreateInvitation(ctx, guest, NewInvitation{"cams", 21, "third@example.com"}, now)
	wantErr(err, ErrInvitationWriteForbidden)
	_, err = s.CreateInvitation(ctx, owner, NewInvitation{"cams", 999, "guest@example.com"}, now)
	wantErr(err, ErrInvitationWriteDeviceNotFound)
	_, err = s.CreateInvitation(ctx, admin, NewInvitation{"connections", 10, "OWNER@example.com"}, now)
	wantErr(err, ErrInvitationWriteOwner)

	cam := create(owner, "cams", 21, "GUEST@example.com")
	_, err = s.CreateInvitation(ctx, owner, NewInvitation{"cams", 21, "guest@example.com"}, now)
	wantErr(err, ErrInvitationWriteDuplicate)
	_, _, err = s.AcceptInvitation(ctx, owner, cam.ID, now)
	wantErr(err, ErrInvitationWriteForbidden)
	wantErr(s.DeclineInvitation(ctx, owner, cam.ID), ErrInvitationWriteForbidden)
	wantErr(s.DeleteInvitation(ctx, other, cam.ID), ErrInvitationWriteNotFound)
	assertRow(cam.ID, "pending", 0)
	accept(cam, 100, 100, true)
	accept(cam, 105, 100, false)
	aut := create(owner, "switches", 31, "guest@example.com")
	for _, inv := range []InvitationWrite{
		create(owner, "cams", 22, "guest@example.com"),     // wrong resource type
		create(owner, "cams", 23, "guest@example.com"),     // different connection
		create(other, "cams", 24, "guest@example.com"),     // mismatched owner
		create(owner, "switches", 32, "guest@example.com"), // manual switch
		create(owner, "switches", 31, "other@example.com"), // different recipient
		create(owner, "cams", 25, "guest@example.com"),     // standalone camera
	} {
		defer assertRow(inv.ID, "pending", 0)
	}
	// Connection owner did not send the invitation but may revoke it later.
	connection := create(admin, "connections", 10, "guest@example.com")
	assertRow(connection.ID, "pending", 2)
	_, _, err = s.AcceptInvitation(ctx, other, connection.ID, now)
	wantErr(err, ErrInvitationWriteNotFound)
	_, _, err = s.AcceptInvitation(ctx, owner, connection.ID, now)
	wantErr(err, ErrInvitationWriteForbidden)
	accept(connection, 101, 101, true)
	assertRow(cam.ID, "", 0)
	assertRow(aut.ID, "", 0)
	accept(connection, 105, 101, false)
	exec(`UPDATE users SET email = 'renamed@example.com' WHERE id = 2`)
	_, err = s.CreateInvitation(ctx, owner, NewInvitation{"switches", 31, "renamed@example.com"}, now)
	wantErr(err, ErrInvitationWriteCovered)
	wantErr(s.DeleteInvitation(ctx, owner, connection.ID), nil)
	assertRow(connection.ID, "", 0)
	newDirect := create(owner, "switches", 31, "renamed@example.com")
	assertRow(newDirect.ID, "pending", 0)
	accept(newDirect, 100, 100, true)
	accept(newDirect, 105, 100, false)
	_, _, err = s.AcceptInvitation(ctx, other, newDirect.ID, now)
	wantErr(err, ErrInvitationWriteNotFound)
	wantErr(s.DeclineInvitation(ctx, other, newDirect.ID), ErrInvitationWriteNotFound)
	wantErr(s.DeclineInvitation(ctx, owner, newDirect.ID), ErrInvitationWriteForbidden)
	assertRow(newDirect.ID, "accepted", guest.UserID)
	wantErr(s.DeclineInvitation(ctx, guest, newDirect.ID), nil)
	assertRow(newDirect.ID, "", 0)
	wantErr(s.DeclineInvitation(ctx, guest, newDirect.ID), ErrInvitationWriteNotFound)
	pending := create(owner, "switches", 31, "renamed@example.com")
	wantErr(s.DeclineInvitation(ctx, guest, pending.ID), nil)
	assertRow(pending.ID, "", 0)
	assertRow(cam.ID, "", 0) // Revocation cannot resurrect consumed direct grants.

	unbound := create(owner, "connections", 12, "rénamed@example.com")
	assertRow(unbound.ID, "pending", 0)
	_, _, err = s.AcceptInvitation(ctx, guest, unbound.ID, now)
	wantErr(err, ErrInvitationWriteNotFound)
	_, _, err = s.AcceptInvitation(ctx, admin, unbound.ID, now)
	wantErr(err, ErrInvitationWriteRecipientAbsent)
	assertRow(unbound.ID, "pending", 0)
	exec(`INSERT INTO users VALUES (5,'rénamed@example.com.au','user')`)
	late := create(owner, "connections", 12, "new-user@example.com")
	exec(`UPDATE users SET email = 'new-user@example.com' WHERE id = 5`)
	if _, changed, err := s.AcceptInvitation(ctx, Principal{UserID: 5, Role: "user"}, late.ID, now); err != nil || !changed {
		t.Fatalf("bind at accept after the account appears: changed=%t, err=%v", changed, err)
	}
	assertRow(late.ID, "accepted", 5)
	wantErr(s.DeclineInvitation(ctx, admin, late.ID), nil)
	assertRow(late.ID, "", 0)

	// A recipient uniqueness collision at the final UPDATE must roll back the
	// preceding deletion of scoped direct invitations.
	rollback := create(owner, "connections", 13, "rollback@example.com")
	bound := create(owner, "connections", 13, "renamed@example.com")
	assertRow(bound.ID, "pending", 2)
	exec(`UPDATE users SET email = 'rollback@example.com' WHERE id = 2`)
	rollbackCam := create(owner, "cams", 26, "rollback@example.com")
	_, _, err = s.AcceptInvitation(ctx, guest, rollback.ID, now)
	wantErr(err, ErrInvitationWriteDuplicate)
	assertRow(rollback.ID, "pending", 0)
	assertRow(rollbackCam.ID, "pending", 0)

	// Either the competing direct create commits first and is consumed, or the
	// connection grant commits first and the direct create is rejected.
	race := create(owner, "connections", 14, "rollback@example.com")
	start := make(chan struct{})
	accepted, created := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		_, _, err := s.AcceptInvitation(ctx, guest, race.ID, now)
		accepted <- err
	}()
	go func() {
		<-start
		_, err := s.CreateInvitation(ctx, owner, NewInvitation{"cams", 27, "rollback@example.com"}, now)
		created <- err
	}()
	close(start)
	wantErr(<-accepted, nil)
	if err := <-created; err != nil {
		wantErr(err, ErrInvitationWriteCovered)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM invitations WHERE device_type = 'cams' AND device_id = 27`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("concurrent direct invite survived coverage: count=%d, err=%v", n, err)
	}
}

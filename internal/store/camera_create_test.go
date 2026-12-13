package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

type createCameraScript struct{ *script }

func (s *createCameraScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s *createCameraScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	step := s.next("exec", query, args)
	return createdUserID(step.affected), step.err
}

func TestCreateCamerasTransaction(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	now := time.Unix(1_700_000_000, 10)
	control, controlPassword, controlPort := "onvif", "control-fixture", int64(80)
	first := NewCamera{Name: "first", Protocol: "rtsp", Address: "192.0.2.1", Port: 554, Enabled: 1,
		Username: "fixture", Password: "stream-fixture", ControlProtocol: &control, ControlPassword: &controlPassword, ControlPort: &controlPort}
	second := NewCamera{Protocol: "rtsp", Address: "192.0.2.2", Port: 65535, Username: "fixture", Password: "stream-fixture"}
	insert := func(c NewCamera, id int64, control, controlPort, controlPassword any) step {
		return step{kind: "exec", query: insertCreatedCamera, args: []any{p.UserID, c.Name, c.Enabled, c.Notify, c.Protocol, c.Address,
			c.Port, c.Path, c.Username, c.Password, control, nil, controlPort, nil, controlPassword, now.Unix(), now.Unix()}, affected: id}
	}
	read := func(c NewCamera, id int64, control, controlPort, controlPassword driver.Value) step {
		cols, args := cameraProjection(p)
		return step{kind: "query", query: `SELECT ` + cols + ` FROM cams AS cam WHERE cam.id = ? AND cam.owner = ?`, args: append(args, id, p.UserID), data: [][]driver.Value{{
			id, p.UserID, c.Name, c.Enabled, c.Protocol, c.Port, control, int64(0), int64(0), int64(0), int64(0), nil, nil, nil, nil, nil, now.Unix(), now.Unix(),
			c.Address, c.Path, c.Notify, c.Username, c.Password, nil, controlPort, nil, controlPassword, nil,
		}}}
	}
	ins1, read1 := insert(first, 22, control, controlPort, controlPassword), read(first, 22, control, controlPort, controlPassword)
	ins2, read2 := insert(second, 23, nil, nil, nil), read(second, 23, nil, nil, nil)
	failure := errors.New("test write error")
	badIns2, badRead2 := ins2, read2
	badIns2.err, badRead2.err = failure, failure
	for _, tc := range []struct {
		name    string
		steps   []step
		wantErr error
	}{
		{"commit ordered rows", []step{{kind: "begin"}, ins1, read1, ins2, read2, {kind: "commit"}}, nil},
		{"rollback second insert failure", []step{{kind: "begin"}, ins1, read1, badIns2, {kind: "rollback"}}, failure},
		{"rollback second read failure", []step{{kind: "begin"}, ins1, read1, ins2, badRead2, {kind: "rollback"}}, failure},
		{"suppress uncommitted results", []step{{kind: "begin"}, ins1, read1, ins2, read2, {kind: "commit", err: failure}}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &createCameraScript{&script{t: t, steps: tc.steps}}
			db := sql.OpenDB(script)
			defer db.Close()
			rows, err := (Store{DB: db}).CreateCameras(context.Background(), p, []NewCamera{first, second}, now)
			if len(script.steps) != 0 {
				t.Fatal("transaction left unconsumed SQL expectations")
			}
			if tc.wantErr != nil {
				if rows != nil || !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected failure with no rows, got %d result(s), %v", len(rows), err)
				}
				return
			}
			if err != nil || len(rows) != 2 || rows[0].ID != 22 || rows[1].ID != 23 {
				t.Fatalf("incorrect ordered insert results: %d row(s), %v", len(rows), err)
			}
			if rows[0].Owner != p.UserID || rows[0].Password != first.Password || *rows[0].ControlPassword != controlPassword || rows[0].AddedAt != now.Unix() || rows[0].UpdatedAt != now.Unix() ||
				rows[1].Enabled != 0 || rows[1].Notify != 0 || rows[1].Name != "" || rows[1].Path != "" || rows[1].ControlPassword != nil || rows[1].Record != 0 || rows[1].ONVIFEnabled != 0 {
				t.Fatal("unexpected persisted camera projection")
			}
		})
	}
}

func TestCreateCamerasGuards(t *testing.T) {
	ctx := context.Background()
	s := Store{}
	p := Principal{UserID: 7}
	good := NewCamera{Protocol: "rtsp", Address: "192.0.2.1", Port: 1, Username: "fixture", Password: strings.Repeat("界", 128)}
	bad := good
	bad.Password += "界"
	for _, tc := range []struct {
		p      Principal
		inputs []NewCamera
		want   error
	}{
		{Principal{Role: "admin"}, []NewCamera{good}, ErrForbidden},
		{p, nil, ErrInvalidCameraCreate},
		{p, make([]NewCamera, MaxCameraCreateBulk+1), ErrInvalidCameraCreate},
		{p, []NewCamera{good, bad}, ErrInvalidCameraCreate},
		{p, []NewCamera{good}, ErrNoDB},
	} {
		if _, err := s.CreateCameras(ctx, tc.p, tc.inputs, time.Time{}); err != tc.want {
			t.Errorf("guard returned %v, want %v", err, tc.want)
		}
	}
}

func TestCreateCamerasMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	// Connection-local fixture: UNIQUE(name) injects a second-row failure.
	if _, err := db.ExecContext(ctx, `CREATE TEMPORARY TABLE cams (
		id INT PRIMARY KEY AUTO_INCREMENT, owner INT NOT NULL, name VARCHAR(255) NOT NULL UNIQUE,
		enabled SMALLINT NOT NULL DEFAULT 0, notify SMALLINT NOT NULL DEFAULT 0, protocol VARCHAR(255),
		address VARCHAR(255), port INT NOT NULL, path VARCHAR(255) NOT NULL, username VARCHAR(255) NOT NULL, password VARCHAR(255) NOT NULL,
		control_protocol VARCHAR(255), control_address VARCHAR(255), control_port INT, control_username VARCHAR(255), control_password VARCHAR(255),
		onvif_enabled SMALLINT NOT NULL DEFAULT 0, onvif_snapshot_enabled SMALLINT NOT NULL DEFAULT 0, onvif_ptz_enabled SMALLINT NOT NULL DEFAULT 0,
		record SMALLINT NOT NULL DEFAULT 0, record_type VARCHAR(255), record_metadata JSON,
		last_used BIGINT, last_used_by INT, last_watched BIGINT, last_watched_by INT,
		updated_at BIGINT NOT NULL, added_at BIGINT NOT NULL, connection_resource_id INT
	) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	p := Principal{UserID: 7}
	now := time.Unix(1_700_000_000, 0)
	first := NewCamera{Name: "test-first", Protocol: "rtsp", Address: "192.0.2.1", Port: 554, Username: "fixture", Password: "stream-fixture"}
	s := Store{DB: db}
	if rows, err := s.CreateCameras(ctx, p, []NewCamera{first, first}, now); err == nil || rows != nil {
		t.Fatal("expected second-row insert failure with no results")
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM cams`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed batch left %d row(s): %v", count, err)
	}
	second := first
	second.Name = "test-second"
	second.Enabled = 1
	rows, err := s.CreateCameras(ctx, p, []NewCamera{first, second}, now)
	if err != nil || len(rows) != 2 {
		t.Fatalf("successful batch returned %d rows: %v", len(rows), err)
	}
	if rows[0].Name != first.Name || rows[1].Name != second.Name || rows[0].ID >= rows[1].ID ||
		rows[0].Owner != p.UserID || rows[1].Owner != p.UserID || rows[0].AddedAt != now.Unix() || rows[1].UpdatedAt != now.Unix() ||
		rows[0].Enabled != 0 || rows[1].Enabled != 1 || rows[0].ControlPort != nil || rows[1].Record != 0 {
		t.Fatal("incorrect persisted camera order, ownership, or defaults")
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM cams WHERE connection_resource_id IS NULL`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("successful batch persisted %d manual camera(s): %v", count, err)
	}
}

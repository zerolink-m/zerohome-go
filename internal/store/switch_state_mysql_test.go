package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"net/netip"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya/local"
)

func testTuyaLocalRefreshMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	owner := privateMutationSchema(t, db)
	owner.SessionID = 8
	mysqlExec(t, db, `CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64), last_seen BIGINT NOT NULL)`)
	mysqlExec(t, db, `INSERT INTO sessions VALUES (8,7,'fixture',?)`, time.Now().Unix())
	// A pinned transaction would prevent the concurrent writer from even
	// acquiring the sole connection while Exchange waits for its reply.
	db.SetMaxOpenConns(1)
	s := Store{DB: db}
	for _, tc := range []struct {
		name, mutation string
		wantErr        error
		wantObserved   int64
	}{
		{"persist", "", nil, 0},
		{"permission revoked", `UPDATE users SET allow_tuya_local=0 WHERE id=7`, ErrSwitchNotFound, 10},
		{"config changed", `UPDATE switches SET control_metadata=JSON_SET(control_metadata,'$.ip','192.0.2.2') WHERE id=42`, ErrSwitchObservationStale, 10},
		{"newer observation", `UPDATE switches SET state_updated_at=20 WHERE id=42`, ErrSwitchObservationStale, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mysqlExec(t, db, `UPDATE users SET allow_tuya_local=1 WHERE id=7`)
			mysqlExec(t, db, `DELETE FROM switches WHERE id=42`)
			mysqlExec(t, db, `INSERT INTO switches (id,owner,enabled,control_protocol,control_metadata,state,state_updated_at,updated_at,added_at)
				VALUES (42,7,1,'tuya_local',?,0,10,2,1)`, fixtureOutletMetadata)

			entered, release := make(chan struct{}), make(chan struct{})
			tr := local.Transport{DeviceID: "fixture", IP: netip.MustParseAddr("192.0.2.1"), Exchange: func(ctx context.Context, _ []byte) ([]byte, error) {
				close(entered)
				select {
				case <-release:
					return hex.DecodeString(fixtureOutletOn)
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			done := make(chan struct{})
			var state int64
			var err error
			go func() {
				defer close(done)
				state, err = s.RefreshTuyaLocalSwitchState(ctx, owner, 42, tr)
			}()
			defer func() { cancel(); <-done }()
			select {
			case <-entered:
			case <-done:
				t.Fatalf("refresh ended before exchange: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if n := db.Stats().InUse; n != 0 {
				t.Fatalf("%d connections held during exchange", n)
			}
			if tc.mutation != "" {
				res, err := db.ExecContext(ctx, tc.mutation)
				if err != nil {
					t.Fatal(err)
				}
				if n, err := res.RowsAffected(); err != nil || n != 1 {
					t.Fatalf("concurrent mutation affected %d rows: %v", n, err)
				}
			}
			start := time.Now().Unix()
			close(release)
			<-done
			var stored, observed, updated int64
			if readErr := db.QueryRowContext(ctx, `SELECT state,state_updated_at,updated_at FROM switches WHERE id=42`).Scan(&stored, &observed, &updated); readErr != nil {
				t.Fatal(readErr)
			}
			if err != tc.wantErr || updated != 2 {
				t.Fatalf("refresh err=%v (want %v), updated_at=%d", err, tc.wantErr, updated)
			}
			if tc.wantErr == nil {
				if state != 1 || stored != 1 || observed < start || observed > time.Now().Unix() {
					t.Fatalf("refresh=%d stored=%d observed=%d", state, stored, observed)
				}
			} else if state != 0 || stored != 0 || observed != tc.wantObserved {
				t.Fatalf("rejected refresh=%d stored=%d observed=%d (want %d)", state, stored, observed, tc.wantObserved)
			}
		})
	}
}

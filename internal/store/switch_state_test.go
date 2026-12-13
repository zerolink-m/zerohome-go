package store

import (
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya/local"
)

func TestReadTuyaLocalSwitchState(t *testing.T) {
	const meta = `{"device_id":"fixture","ip":"192.0.2.1","local_key":"0123456789abcdef"}`
	// Synthetic Tuya 3.3 replies with opposite boolean values on DPS 1 and 2.
	const off = "000055aa000000010000000a0000003c00000000f24799fe0fff17cc9f964a40989b0d28f8c7f6557761be4dda1ad04f05c2166c70c32cfa4202f6b6a6aa0b39cabfa009129f40fc0000aa55"
	const on = "000055aa000000010000000a0000002c00000000c27ee03f8be481e63320de7dc6eb4296269e01c846b5008a2624582e5aecb02ce39490d10000aa55"
	for _, required := range []string{
		"u.id = sw.owner", "sw.id = ?", "sw.enabled = 1", "u.allow_tuya_local = 1",
		"CAST(sw.control_protocol AS BINARY) = 'tuya_local'", "CAST(sw.added_by AS BINARY) = 'user'",
		"sw.connection_id IS NULL", "sw.external_id IS NULL", "sw.external_switch_channel IS NULL",
		"sw.is_main = 0", "sw.parent IS NULL", "NOT EXISTS (SELECT 1 FROM switches AS child WHERE child.parent = sw.id)",
	} {
		if !strings.Contains(localOutletQuery, required) {
			t.Fatalf("missing outlet restriction %q", required)
		}
	}
	for _, tc := range []struct {
		name, raw, reply string
		admin            bool
		want             int64
		wantErr          error
	}{
		{name: "owner off", raw: meta, reply: off},
		{name: "admin on", admin: true, raw: meta[:len(meta)-1] + `,"version":"3.3"}`, reply: on, want: 1},
		{name: "invisible or ineligible", wantErr: ErrSwitchNotFound},
		{name: "bad JSON", raw: "{", wantErr: local.ErrMetadata},
		{name: "channel override", raw: meta[:len(meta)-1] + `,"dp_code":"switch_2"}`, wantErr: local.ErrMetadata},
		{name: "ambiguous mapping", raw: meta[:len(meta)-1] + `,"dp_codes":[1,2]}`, wantErr: local.ErrMetadata},
		{name: "wrong device", raw: strings.Replace(meta, "fixture", "other", 1), wantErr: local.ErrScope},
		{name: "wrong destination", raw: strings.Replace(meta, "192.0.2.1", "192.0.2.2", 1), wantErr: local.ErrScope},
		{name: "invalid response", raw: meta, reply: "00", wantErr: local.ErrStatus},
		{name: "transport failure", raw: meta, reply: "fail", wantErr: local.ErrTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := Principal{UserID: 7, Role: "user"}
			read := step{kind: "query", query: localOutletQuery, args: []any{int64(42)}}
			if tc.admin {
				p.Role = "admin"
			} else {
				read.query += ` AND sw.owner = ?`
				read.args = append(read.args, p.UserID)
			}
			if tc.raw != "" {
				read.data = [][]driver.Value{{[]byte(tc.raw)}}
			}
			s := testStore(t, read)
			called := false
			tr := local.Transport{DeviceID: "fixture", IP: netip.MustParseAddr("192.0.2.1"), Exchange: func(ctx context.Context, req []byte) ([]byte, error) {
				if _, ok := ctx.Deadline(); !ok || called || len(req) < 12 || binary.BigEndian.Uint32(req[8:]) != 10 {
					t.Fatal("expected a single bounded status query")
				}
				called = true
				if tc.reply == "fail" {
					return nil, errors.New("private transport details")
				}
				return hex.DecodeString(tc.reply)
			}}
			got, err := s.ReadTuyaLocalSwitchState(t.Context(), p, 42, tr)
			if got != tc.want || err != tc.wantErr || called != (tc.reply != "") {
				t.Fatalf("state=%d err=%v exchange=%t", got, err, called)
			}
		})
	}
}

func TestReadTuyaLocalSwitchStatePreconditions(t *testing.T) {
	s := testStore(t)
	owner := Principal{UserID: 7, Role: "user"}
	for _, tc := range []struct {
		p    Principal
		id   int64
		want error
	}{
		{Principal{}, 42, ErrForbidden},
		{Principal{Role: "admin"}, 42, ErrForbidden},
		{Principal{UserID: 7, Role: "guest"}, 42, ErrForbidden},
		{owner, 0, ErrSwitchNotFound},
		{owner, 42, local.ErrScope},
	} {
		if _, err := s.ReadTuyaLocalSwitchState(t.Context(), tc.p, tc.id, local.Transport{}); err != tc.want {
			t.Errorf("got %v, want %v", err, tc.want)
		}
	}
}

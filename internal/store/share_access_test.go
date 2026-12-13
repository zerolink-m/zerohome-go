package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
)

const checkShareAccessSQL = "SELECT `type`, device_type, device_id, filename FROM sharings WHERE id = ?"

func TestCheckShareAccess(t *testing.T) {
	ctx := context.Background()
	stream := ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}
	record := ShareScope{Type: "record", DeviceType: "cams", DeviceID: 42, Filename: "test.mp4"}
	switchUse := ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: 42}
	dbErr := errors.New("test database error")
	for _, tc := range []struct {
		name           string
		scope          ShareScope
		row            []driver.Value
		dbErr, wantErr error
	}{
		{"stream", stream, []driver.Value{"stream", "cams", int64(42), nil}, nil, nil},
		{"record", record, []driver.Value{"record", "cams", int64(42), "test.mp4"}, nil, nil},
		{"switch", switchUse, []driver.Value{"device_use", "switches", int64(42), nil}, nil, nil},
		{"wrong type", stream, []driver.Value{"record", "cams", int64(42), nil}, nil, ErrShareNotFound},
		{"wrong device type", stream, []driver.Value{"stream", "switches", int64(42), nil}, nil, ErrShareNotFound},
		{"wrong device ID", stream, []driver.Value{"stream", "cams", int64(13), nil}, nil, ErrShareNotFound},
		{"case difference", record, []driver.Value{"record", "cams", int64(42), "Test.mp4"}, nil, ErrShareNotFound},
		{"normalization difference", record, []driver.Value{"record", "cams", int64(42), "test.mp4 "}, nil, ErrShareNotFound},
		{"NULL filename", record, []driver.Value{"record", "cams", int64(42), nil}, nil, ErrShareNotFound},
		{"nonrecord filename ignored as in Python", stream, []driver.Value{"stream", "cams", int64(42), "ignored"}, nil, nil},
		{"revoked or missing", stream, nil, nil, ErrShareNotFound},
		{"database error", stream, nil, dbErr, dbErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := step{kind: "query", query: checkShareAccessSQL, args: []any{int64(7)}, err: tc.dbErr}
			if tc.row != nil {
				query.data = [][]driver.Value{tc.row}
			}
			if err := testStore(t, query).CheckShareAccess(ctx, 7, tc.scope); !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v; want %v", err, tc.wantErr)
			}
		})
	}
	if err := (Store{}).CheckShareAccess(ctx, 7, stream); !errors.Is(err, ErrNoDB) {
		t.Fatalf("no database: %v", err)
	}
	if err := testStore(t).CheckShareAccess(ctx, 7, ShareScope{}); !errors.Is(err, ErrShareInvalidScope) {
		t.Fatalf("invalid scope: %v", err)
	}
}

func TestCheckShareAccessAfterRevoke(t *testing.T) {
	ctx := context.Background()
	scope := ShareScope{Type: "stream", DeviceType: "cams", DeviceID: 42}
	const id int64 = 7
	s := testStore(t,
		step{kind: "query", query: checkShareAccessSQL, args: []any{id}, data: [][]driver.Value{{"stream", "cams", int64(42), nil}}},
		step{kind: "begin"},
		step{kind: "exec", query: "DELETE FROM sharings WHERE uid = ? AND id IN (?)", args: []any{int64(11), id}, affected: 1},
		step{kind: "commit"},
		step{kind: "query", query: checkShareAccessSQL, args: []any{id}},
	)
	if err := s.CheckShareAccess(ctx, id, scope); err != nil {
		t.Fatalf("before revoke: %v", err)
	}
	if err := s.RevokeShares(ctx, Principal{UserID: 11}, []int64{id}); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := s.CheckShareAccess(ctx, id, scope); !errors.Is(err, ErrShareNotFound) {
		t.Fatalf("after revoke: %v", err)
	}
}

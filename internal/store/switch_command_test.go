package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/netip"
	"testing"
	"time"
)

func TestCommandSwitch(t *testing.T) {
	const at = int64(3000000)
	now := func() time.Time { return time.Unix(at, 0) }
	p := Principal{UserID: 7, SessionID: 8, Role: "user"}
	args := []any{p.SessionID, p.UserID, p.Role, int64(42)}
	lookup := func(owner, seen, observed int64, meta string) step {
		return step{kind: "query", query: refreshOutlet + `)`, args: args, data: [][]driver.Value{{owner, meta, int64(1), int64(2), int64(0), observed, seen}}}
	}
	read := lookup(7, at, at-1, fixtureOutletMetadata)
	lock := read
	lock.query = refreshOutlet + ` FOR UPDATE) FOR UPDATE`
	changed := lookup(7, at, at, fixtureOutletMetadata)
	changed.query = lock.query
	begin := step{kind: "begin"}
	write := step{kind: "exec", query: writeTuyaState, args: []any{int64(1), at, int64(42), at - 1}, affected: 1}
	failed := errors.New("private error")
	for _, tc := range []struct {
		name                string
		steps               []step
		dispatch, confirmed bool
		observed            int64
		failure, want       error
	}{
		{name: "ineligible", steps: []step{{kind: "query", query: read.query, args: args}}, want: ErrSwitchNotFound},
		{name: "wrong owner", steps: []step{lookup(9, at, at-1, fixtureOutletMetadata)}, want: ErrSwitchNotFound},
		{name: "expired", steps: []step{lookup(7, 1, at-1, fixtureOutletMetadata)}, want: ErrTokenExpired},
		{name: "wrong target", steps: []step{lookup(7, at, at-1, `{"ip":"192.0.2.2","device_id":"fixture","local_key":"0123456789abcdef"}`)}, want: ErrSwitchNotFound},
		{name: "tie", steps: []step{lookup(7, at, at, fixtureOutletMetadata)}, want: ErrSwitchObservationStale},
		{name: "provider error", steps: []step{read}, dispatch: true, failure: failed, want: ErrSwitchUnconfirmed},
		{name: "accepted only", steps: []step{read}, dispatch: true, observed: 1, want: ErrSwitchUnconfirmed},
		{name: "mismatch", steps: []step{read}, dispatch: true, confirmed: true, want: ErrSwitchUnconfirmed},
		{name: "racing update", steps: []step{read, begin, changed, {kind: "rollback"}}, dispatch: true, confirmed: true, observed: 1, want: ErrSwitchObservationStale},
		{name: "commit failed", steps: []step{read, begin, lock, write, {kind: "commit", err: failed}}, dispatch: true, confirmed: true, observed: 1, want: failed},
		{name: "confirmed", steps: []step{read, begin, lock, write, {kind: "commit"}}, dispatch: true, confirmed: true, observed: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			c := SwitchCommander{SwitchID: 42, OwnerID: 7, IP: netip.MustParseAddr("192.0.2.1"), DeviceID: "fixture", Set: func(ctx context.Context, state int64) (int64, bool, error) {
				if _, ok := ctx.Deadline(); !ok || called || state != 1 {
					t.Fatal("unexpected dispatch")
				}
				called = true
				return tc.observed, tc.confirmed, tc.failure
			}}
			got, err := testStore(t, tc.steps...).commandSwitch(t.Context(), p, 42, 1, c, now)
			if err != tc.want || called != tc.dispatch || err == nil && got != now() || err != nil && !got.IsZero() {
				t.Fatalf("at=%v err=%v called=%v", got, err, called)
			}
		})
	}
}

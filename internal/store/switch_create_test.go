package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCreateSwitchesTransaction(t *testing.T) {
	p := Principal{UserID: 7, Role: "admin"}
	now := time.Unix(123, 456)
	cloud, err := NewManualSwitch("", 0, 0, "tuya_cloud", map[string]any{"endpoint": "https://OPENAPI.tuyaeu.com/", "access_id": "id", "access_secret": "test", "device_id": "d"})
	if err != nil {
		t.Fatal(err)
	}
	const metadata = `{"access_id":"id","access_secret":"test","device_id":"d","dp_code":null,"dp_codes":null,"endpoint":"https://OPENAPI.tuyaeu.com/","region":null}`
	local, err := NewManualSwitch("local", 1, 1, "tuya_local", map[string]any{"device_id": "d", "ip": "192.0.2.1", "local_key": "k", "version": "3.3"})
	if err != nil {
		t.Fatal(err)
	}
	action := map[string]any{"request": map[string]any{"method": "GET", "url": "http://127.0.0.1/"}}
	custom, err := NewManualSwitch("", 0, 0, "custom", map[string]any{"on": action, "off": action})
	if err != nil {
		t.Fatal(err)
	}
	lock := func(allow int64, addresses bool) step {
		return step{kind: "query", query: lockSwitchOwner, args: []any{p.UserID}, data: [][]driver.Value{{allow, addresses}}}
	}
	ins := func(name string, flag int64, protocol, raw string, id int64) step {
		return step{kind: "exec", query: insertManualSwitch, args: []any{p.UserID, name, flag, flag, protocol, raw, now.Unix(), now.Unix(), now.Unix()}, affected: id}
	}
	first := ins("", 0, "tuya_cloud", metadata, 19)
	second := ins("local", 1, "tuya_local", `{"device_id":"d","ip":"192.0.2.1","local_key":"k","version":"3.3"}`, 24)
	third := ins("", 0, "custom", custom.metadata, 33)
	failure := errors.New("write failed")
	bad := second
	bad.err = failure
	commit, rollback := step{kind: "commit"}, step{kind: "rollback"}
	for _, tc := range []struct {
		name    string
		partial bool
		inputs  []ManualSwitch
		steps   []step
		wantErr error
		ids     []int64
	}{
		{"ordered", false, []ManualSwitch{cloud, local, custom}, []step{lock(1, true), first, second, third, commit}, nil, []int64{19, 24, 33}},
		{"permission rollback", false, []ManualSwitch{cloud, local}, []step{lock(0, true), first, rollback}, ErrSwitchTuyaLocalDenied, nil},
		{"local address rollback", false, []ManualSwitch{custom}, []step{lock(1, false), rollback}, ErrSwitchAddressDenied, nil},
		{"partial", true, []ManualSwitch{cloud, local, custom}, []step{lock(0, false), first, commit}, nil, []int64{19, 0, 0}},
		{"none allowed", true, []ManualSwitch{custom}, []step{lock(0, false), rollback}, nil, []int64{0}},
		{"sql rollback", true, []ManualSwitch{cloud, local}, []step{lock(1, true), first, bad, rollback}, failure, nil},
		{"commit failure", true, []ManualSwitch{cloud}, []step{lock(1, false), first, {kind: "commit", err: failure}}, failure, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &createCameraScript{&script{t: t, steps: append([]step{{kind: "begin"}}, tc.steps...)}}
			db := sql.OpenDB(script)
			defer db.Close()
			rows, err := (Store{DB: db}).CreateSwitches(context.Background(), p, tc.inputs, tc.partial, now)
			if len(script.steps) != 0 || !errors.Is(err, tc.wantErr) || len(rows) != len(tc.ids) {
				t.Fatalf("rows=%d err=%v remaining=%d", len(rows), err, len(script.steps))
			}
			for i, id := range tc.ids {
				row, in := rows[i].Switch, tc.inputs[i]
				if id == 0 {
					want := ErrSwitchTuyaLocalDenied
					if in.protocol == "custom" {
						want = ErrSwitchAddressDenied
					}
					if rows[i].Err != want || row.ID != 0 {
						t.Fatal("wrong permission failure")
					}
					continue
				}
				if rows[i].Err != nil || row.ID != id || row.Owner != p.UserID || row.Name != in.name || row.Enabled != in.enabled || *row.Notify != in.notify || row.State != 0 || row.LastUsed != nil || row.LastUsedBy != nil || row.StateUpdatedAt != 123 || row.UpdatedAt != 123 || row.AddedAt != 123 || *row.ControlProtocol != in.protocol || string(row.ControlMetadata) != in.metadata {
					t.Fatal("unexpected created switch")
				}
			}
		})
	}
}

func TestManualSwitchMetadata(t *testing.T) {
	req := map[string]any{"method": "GET", "url": "https://1.1.1.1:443/on"}
	action := map[string]any{"request": req}
	meta := map[string]any{"on": action, "off": action}
	in, err := NewManualSwitch("", 0, 0, "custom", meta)
	if err != nil || in.needsLocal || !strings.Contains(in.metadata, `"body":null,"headers":{}`) || !strings.Contains(in.metadata, `"response":null`) || !strings.Contains(in.metadata, `"sync":null`) {
		t.Fatal("missing custom defaults")
	}
	for _, url := range []string{"http://example.invalid", "http://[::1]", "http://user@1.1.1.1", "http://1.1.1.1:0", "http://1.1.1.1#fragment", "http://224.0.0.1", "http://0.0.0.0", "http://127.1"} {
		req["url"] = url
		if _, err := NewManualSwitch("", 0, 0, "custom", meta); err == nil {
			t.Errorf("accepted %s", url)
		}
	}
	req["url"] = "http://100.64.0.1"
	meta["sync"] = action
	if _, err := NewManualSwitch("", 0, 0, "custom", meta); err == nil {
		t.Fatal("accepted sync without response")
	}
	action["response"] = map[string]any{"path": "status://", "map": map[string]any{"200": json.Number("1")}}
	sync, err := NewManualSwitch("", 0, 0, "custom", meta)
	if err != nil || !sync.needsLocal || !strings.Contains(in.metadata, "1.1.1.1") {
		t.Fatal("incorrect address policy or mutable snapshot")
	}
	req["extra"] = true
	if _, err := NewManualSwitch("", 0, 0, "custom", meta); err == nil {
		t.Fatal("accepted unknown request key")
	}
	cloud := map[string]any{"access_id": "id", "access_secret": "k", "endpoint": "eu", "device_id": "d", "dp_codes": []any{"switch_1"}}
	if _, err := NewManualSwitch("", 0, 0, "tuya_cloud", cloud); err != nil {
		t.Fatal(err)
	}
	for key, v := range map[string]any{"dp_code": "also", "region": "123456789", "extra": true, "endpoint": "untrusted.invalid", "dp_codes": []any{""}} {
		old := cloud[key]
		cloud[key] = v
		if _, err := NewManualSwitch("", 0, 0, "tuya_cloud", cloud); err == nil {
			t.Errorf("accepted invalid %s", key)
		}
		delete(cloud, key)
		if old != nil {
			cloud[key] = old
		}
	}
	for _, p := range []Principal{{}, {UserID: 1, Role: "guest"}} {
		if _, err := (Store{}).CreateSwitches(context.Background(), p, []ManualSwitch{in}, false, time.Now()); err != ErrForbidden {
			t.Fatal("invalid principal")
		}
	}
	if _, err := (Store{}).CreateSwitches(context.Background(), Principal{UserID: 1, Role: "user"}, []ManualSwitch{{}}, false, time.Now()); err != ErrInvalidSwitchCreate {
		t.Fatal("accepted unvalidated input")
	}
}

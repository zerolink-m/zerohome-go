package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
)

// Synthetic OpenSSL fixtures: Dev, switch_1 on at 120s plus unknown switch_9
// on at 160s; Dev, switch_1 off at 140s.
const tuyaOn = `{"data":"2AtyO6sFvJJ4/StoBatQuVreMs7yMr9vr+xkkq2jrCMr44dDwl09AzfGAL90YkY3qtVfdfvLFEMb8hW1Ermyv6px7uBtD7A8kMqJ8Byn/AvoZxKGputPIYMza0u8DCUoUWod0D90UNjisfSS5kSuV9noBtuaAy+F4DKA6oEn2Sk="}`
const tuyaOff = `{"data":"2AtyO6sFvJJ4/StoBatQuVreMs7yMr9vr+xkkq2jrCMr44dDwl09AzfGAL90YkY3VBEHvz7otoyN7L+bhGXkAkPg3smLROjwviIo8u8ipv0="}`
const tuyaProject = `"access_id":"account","access_secret":"fixture-0123456789abcdef-extra","endpoint":"openapi.tuyaeu.com"`
const tuyaMeta = `{` + tuyaProject + `,"tuya_uid":"user"}`

func applyTuyaFixture(s Store, raw string) (int, error) {
	source := tuya.EventSource{AccessID: "account", AccessSecret: "fixture-0123456789abcdef-extra", Endpoint: "eu", TuyaUID: "user"}
	return s.ApplyTuyaEvent(context.Background(), 7, 8, source, []byte(raw), time.Unix(200, 0).UTC())
}

func tuyaConnection(meta string) step {
	q := step{kind: "query", query: `SELECT c.meta, k.credentials FROM connections AS c
 LEFT JOIN connection_credentials AS k ON k.connection_id = c.id
 WHERE c.id = ? AND c.uid = ? AND c.enabled = 1
 AND CAST(c.provider AS BINARY) = 'tuya_cloud' FOR UPDATE`, args: []any{int64(7), int64(8)}}
	if meta != "" {
		q.data = [][]driver.Value{{[]byte(meta), nil}}
	}
	return q
}

func tuyaDevice(master, child, childTime, sibling int64) step {
	const prefix = `{` + tuyaProject + `,"device_id":"Dev",`
	return step{kind: "query", query: `SELECT id, is_main, parent, external_switch_channel, state, state_updated_at, notify, name, control_metadata
 FROM switches WHERE connection_id = ? AND owner = ? AND enabled = 1
 AND CAST(external_id AS BINARY) = CAST(? AS BINARY)
 AND CAST(added_by AS BINARY) = 'auto' AND CAST(control_protocol AS BINARY) = 'tuya_cloud'
 ORDER BY is_main DESC, id FOR UPDATE`, args: []any{int64(7), int64(8), "Dev"}, data: [][]driver.Value{
		{int64(10), int64(1), nil, nil, master, int64(100), int64(0), "master", []byte(prefix + `"dp_codes":["switch_1","switch_2"]}`)},
		{int64(11), int64(0), int64(10), "switch_1", child, childTime, int64(1), "", []byte(prefix + `"dp_code":"switch_1"}`)},
		{int64(12), int64(0), int64(10), "switch_2", sibling, int64(100), int64(0), "other", []byte(prefix + `"dp_code":"switch_2"}`)},
	}}
}

func TestTuyaEventScope(t *testing.T) {
	for _, meta := range []string{"", "null", "{", strings.Replace(tuyaMeta, "account", "Account", 1), strings.Replace(tuyaMeta, "-extra", "-rotated", 1), strings.Replace(tuyaMeta, "user", "User", 1), strings.Replace(tuyaMeta, "tuyaeu", "tuyaus", 1)} {
		s := testStore(t, step{kind: "begin"}, tuyaConnection(meta), step{kind: "rollback"})
		if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != nil {
			t.Fatalf("scope: %d %v", n, err)
		}
	}
	for _, name := range []string{"missing", "master only", "missing sibling", "wrong parent", "stale project", "wrong code", "wrong device", "replay", "older"} {
		t.Run(name, func(t *testing.T) {
			device := tuyaDevice(0, 0, 100, 0)
			switch name {
			case "missing":
				device.data = nil
			case "master only":
				device.data = device.data[:1]
			case "missing sibling":
				device.data = device.data[:2]
			case "wrong parent":
				device.data[1][2] = int64(20)
			case "stale project":
				device.data[1][8] = strings.Replace(string(device.data[1][8].([]byte)), "account", "Account", 1)
			case "wrong code":
				device.data[1][3] = "switch_3"
			case "wrong device":
				device.data[0][8] = strings.Replace(string(device.data[0][8].([]byte)), "Dev", "dev", 1)
			case "replay":
				device.data[1][5] = int64(120)
			case "older":
				device.data[1][5] = int64(130)
			}
			s := testStore(t, step{kind: "begin"}, tuyaConnection(tuyaMeta), device, step{kind: "rollback"})
			if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != nil {
				t.Fatalf("unexpected result %d %v", n, err)
			}
		})
	}
}

const tuyaPublic = `{"access_id":"account","endpoint":"openapi.tuyaeu.com","tuya_uid":"user"}`

func tuyaSealedConnection(t *testing.T) step {
	t.Helper()
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	q := tuyaConnection(tuyaPublic)
	q.data[0][1] = syncEnvelope(t, 8, 7, "tuya_cloud", tuyaMeta)
	return q
}

func syncedTuyaDevice(device step) step {
	for _, row := range device.data {
		row[8] = strings.Replace(string(row[8].([]byte)), tuyaProject+",", "", 1)
	}
	return device
}

func TestTuyaEventSealedScope(t *testing.T) {
	for _, name := range []string{"wrong owner", "wrong connection", "wrong provider", "missing key", "corrupt", "no downgrade", "public mismatch", "missing", "rotated", "other project", "other region", "other user"} {
		t.Run(name, func(t *testing.T) {
			q := tuyaSealedConnection(t)
			want := error(ErrTuyaEventDB)
			switch name {
			case "wrong owner":
				q.data[0][1] = syncEnvelope(t, 9, 7, "tuya_cloud", tuyaMeta)
			case "wrong connection":
				q.data[0][1] = syncEnvelope(t, 8, 9, "tuya_cloud", tuyaMeta)
			case "wrong provider":
				q.data[0][1] = syncEnvelope(t, 8, 7, "other", tuyaMeta)
			case "missing key":
				t.Setenv(connectionKeyEnv, "")
			case "corrupt":
				q.data[0][1] = `{"aes256gcm_v1":"private-invalid-value"}`
			case "no downgrade":
				q.data[0] = []driver.Value{tuyaMeta, "invalid"}
			case "public mismatch":
				q.data[0][0] = syncMeta
			case "missing":
				q.data[0][1], want = nil, nil
			case "rotated":
				// Same AES event key slice, different full credential.
				q.data[0][1] = syncEnvelope(t, 8, 7, "tuya_cloud", strings.Replace(tuyaMeta, "extra", "rotated", 1))
				want = nil
			default:
				old := map[string]string{"other project": "account", "other region": "tuyaeu", "other user": "user"}[name]
				q.data[0][0] = strings.Replace(tuyaPublic, old, "tuyaus", 1)
				q.data[0][1] = syncEnvelope(t, 8, 7, "tuya_cloud", strings.Replace(tuyaMeta, old, "tuyaus", 1))
				want = nil
			}
			s := testStore(t, step{kind: "begin"}, q, step{kind: "rollback"})
			if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != want {
				t.Fatal("expected isolated rollback with redacted result")
			}
		})
	}
}

func TestTuyaEventSyncedScope(t *testing.T) {
	for _, name := range []string{"legacy connection", "partial project", "stale project", "wrong uid", "wrong device", "wrong parent", "duplicate", "invalid sibling", "wrong code", "missing child"} {
		t.Run(name, func(t *testing.T) {
			q := tuyaSealedConnection(t)
			device := syncedTuyaDevice(tuyaDevice(0, 0, 100, 0))
			switch name {
			case "legacy connection":
				q = tuyaConnection(tuyaMeta)
			case "partial project":
				device.data[1][8] = `{"device_id":"Dev","dp_code":"switch_1","endpoint":"eu"}`
			case "stale project":
				device.data[1][8] = `{` + strings.Replace(tuyaProject, "account", "other", 1) + `,"device_id":"Dev","dp_code":"switch_1"}`
			case "wrong uid":
				device.data[1][8] = `{` + tuyaProject + `,"tuya_uid":"other","device_id":"Dev","dp_code":"switch_1"}`
			case "wrong device":
				device.data[1][8] = `{"device_id":"dev","dp_code":"switch_1"}`
			case "wrong parent":
				device.data[2][2] = int64(11)
			case "duplicate":
				device.data[0][8] = `{"device_id":"Dev","dp_codes":["switch_1","switch_2","switch_2"]}`
			case "invalid sibling":
				device.data[0][8] = `{"device_id":"Dev","dp_codes":["switch_1","other"]}`
				device.data[2][3], device.data[2][8] = "other", `{"device_id":"Dev","dp_code":"other"}`
			case "wrong code":
				device.data[1][8] = `{"device_id":"Dev","dp_code":"switch_2"}`
			case "missing child":
				device.data = device.data[:2]
			}
			s := testStore(t, step{kind: "begin"}, q, device, step{kind: "rollback"})
			if n, err := applyTuyaFixture(s, tuyaOn); n != 0 || err != nil {
				t.Fatalf("unexpected result %d %v", n, err)
			}
		})
	}
}

func TestTuyaEventTransaction(t *testing.T) {
	write := func(id, state, at int64) step {
		return step{kind: "exec", query: writeTuyaState, args: []any{state, at, id, int64(100)}, affected: 1}
	}
	job := func(value, clock string) step {
		return step{kind: "exec", query: enqueueTuyaChange, args: []any{int64(11), "\U0001F50C Устройство 11 изменило состояние: " + value + "\n\nВремя: 01.01.1970 " + clock, int64(200), int64(200), int64(200)}, affected: 1}
	}
	on := write(11, 1, 120)
	notify := job("включено", "00:02:00")
	master := write(10, 1, 120)
	failed := notify
	failed.err = errors.New("private driver error")
	missed := master
	missed.affected = 0
	newerMaster := tuyaDevice(0, 0, 100, 0)
	newerMaster.data[0][5] = int64(130)
	for _, tc := range []struct {
		name, raw string
		device    step
		steps     []step
		want      int
		err       error
	}{
		{"child and master", tuyaOn, tuyaDevice(0, 0, 100, 0), []step{on, notify, master, {kind: "commit"}}, 2, nil},
		{"sibling keeps master on", tuyaOff, tuyaDevice(1, 1, 100, 1), []step{write(11, 0, 140), job("выключено", "00:02:20"), {kind: "commit"}}, 1, nil},
		{"unchanged fences replay", tuyaOn, tuyaDevice(1, 1, 100, 0), []step{on, {kind: "commit"}}, 0, nil},
		{"newer master", tuyaOn, newerMaster, []step{on, notify, {kind: "rollback"}}, 0, nil},
		{"queue failure", tuyaOn, tuyaDevice(0, 0, 100, 0), []step{on, failed, {kind: "rollback"}}, 0, ErrTuyaEventDB},
		{"master update missed", tuyaOn, tuyaDevice(0, 0, 100, 0), []step{on, notify, missed, {kind: "rollback"}}, 0, ErrTuyaEventDB},
		{"commit failure", tuyaOn, tuyaDevice(0, 0, 100, 0), []step{on, notify, master, {kind: "commit", err: failed.err}}, 0, ErrTuyaEventDB},
	} {
		check := func(t *testing.T, connection, device step) {
			t.Helper()
			s := testStore(t, append([]step{{kind: "begin"}, connection, device}, tc.steps...)...)
			if n, err := applyTuyaFixture(s, tc.raw); n != tc.want || err != tc.err {
				t.Fatalf("got %d %v", n, err)
			}
		}
		t.Run("legacy/"+tc.name, func(t *testing.T) {
			check(t, tuyaConnection(tuyaMeta), tc.device)
		})
		t.Run("synced/"+tc.name, func(t *testing.T) {
			check(t, tuyaSealedConnection(t), syncedTuyaDevice(tc.device))
		})
	}
}

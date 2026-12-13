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
	q := step{kind: "query", query: `SELECT meta FROM connections WHERE id = ? AND uid = ? AND enabled = 1
 AND CAST(provider AS BINARY) = 'tuya_cloud' FOR UPDATE`, args: []any{int64(7), int64(8)}}
	if meta != "" {
		q.data = [][]driver.Value{{[]byte(meta)}}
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
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}, tuyaConnection(tuyaMeta), tc.device}, tc.steps...)...)
			if n, err := applyTuyaFixture(s, tc.raw); n != tc.want || err != tc.err {
				t.Fatalf("got %d %v", n, err)
			}
		})
	}
}

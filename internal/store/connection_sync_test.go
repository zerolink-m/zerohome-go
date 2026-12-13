package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

const syncMeta = `{"access_id":"project","endpoint":"eu","tuya_uid":"linked"}`
const syncSecret = `{"access_id":"project","endpoint":"eu","tuya_uid":"linked","access_secret":"hidden-value"}`

func syncEnvelope(t *testing.T, owner, id int64, provider, plain string) string {
	t.Helper()
	box, err := connectionBox()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string][]byte{"aes256gcm_v1": box.Seal(nil, nil, []byte(plain), connectionAAD(owner, id, provider))})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

type syncTransport func(*http.Request) (*http.Response, error)

func (f syncTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestConnectionSyncGuards(t *testing.T) {
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	sealed := syncEnvelope(t, 8, 7, "tuya_cloud", syncSecret)
	p := Principal{UserID: 8, Role: "admin"}
	deny := syncTransport(func(*http.Request) (*http.Response, error) { t.Fatal("unexpected provider access"); return nil, nil })
	for _, tc := range []struct {
		name         string
		enabled      int64
		meta, sealed string
		want         error
	}{
		{"disabled", 0, syncMeta, sealed, ErrConnectionDisabled},
		{"legacy", 1, syncMeta, syncSecret, ErrConnectionSync},
		{"missing", 1, syncMeta, "", ErrConnectionSync},
		{"version", 1, syncMeta, strings.Replace(sealed, "v1", "v2", 1), ErrConnectionSync},
		{"mixed", 1, syncMeta, strings.Replace(sealed, "{", `{"password":"secret",`, 1), ErrConnectionSync},
		{"owner AAD", 1, syncMeta, syncEnvelope(t, 9, 7, "tuya_cloud", syncSecret), ErrConnectionSync},
		{"id AAD", 1, syncMeta, syncEnvelope(t, 8, 9, "tuya_cloud", syncSecret), ErrConnectionSync},
		{"provider AAD", 1, syncMeta, syncEnvelope(t, 8, 7, "other", syncSecret), ErrConnectionSync},
		{"public mismatch", 1, strings.Replace(syncMeta, "linked", "other", 1), sealed, ErrConnectionSync},
		{"unsupported origin", 1, strings.Replace(syncMeta, "eu", "example.invalid", 1), syncEnvelope(t, 8, 7, "tuya_cloud", strings.Replace(syncSecret, "eu", "example.invalid", 1)), ErrConnectionSync},
		{"wrong key", 1, syncMeta, sealed, ErrConnectionSync},
		{"missing key", 1, syncMeta, sealed, ErrConnectionKeyUnavailable},
		{"foreign or unsupported", 1, syncMeta, sealed, ErrConnectionNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "wrong key" {
				t.Setenv(connectionKeyEnv, strings.Repeat("cd", 32))
			}
			if tc.name == "missing key" {
				t.Setenv(connectionKeyEnv, "")
			}
			read := step{kind: "query", query: readSyncConnection, args: []any{int64(7), p.UserID}, data: [][]driver.Value{{tc.enabled, int64(3), tc.meta, tc.sealed}}}
			if tc.want == ErrConnectionNotFound {
				read.data = nil
			}
			s := ConnectionSync{testStore(t, read), deny}
			row, err := s.SyncConnection(context.Background(), p, 7)
			if err != tc.want || row.ID != 0 {
				t.Fatalf("unexpected result %v", err)
			}
		})
	}
}

type syncScript struct{ *script }

func (s *syncScript) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *syncScript) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == insertInventory {
		step := s.next("exec", query, args)
		return createdUserID(step.affected), step.err
	}
	return s.script.ExecContext(ctx, query, args)
}

func TestConnectionSyncSQLScope(t *testing.T) {
	for _, query := range []string{lockInventory, updateInventory} {
		for _, predicate := range []string{"connection_id = ?", "owner = ?", "CAST(added_by AS BINARY) = 'auto'", "CAST(control_protocol AS BINARY) = 'tuya_cloud'"} {
			if !strings.Contains(query, predicate) {
				t.Fatalf("missing inventory scope %s", predicate)
			}
		}
	}
	if !strings.Contains(readSyncConnection, "c.id = ? AND c.uid = ? AND CAST(c.provider AS BINARY) = 'tuya_cloud'") || !strings.Contains(finishSyncConnection, "id = ? AND uid = ? AND CAST(provider AS BINARY) = 'tuya_cloud' AND enabled = 1 AND sync_revision = ?") {
		t.Fatal("missing owner or provider fence")
	}
}

func TestConnectionSyncTransaction(t *testing.T) {
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	sealed := syncEnvelope(t, 8, 7, "tuya_cloud", syncSecret)
	const id, owner, at int64 = 7, 8, 700
	p := Principal{UserID: owner, Role: "user"}
	read := step{kind: "query", query: readSyncConnection, args: []any{id, owner}, data: [][]driver.Value{{int64(1), int64(3), syncMeta, sealed}}}
	lock := read
	lock.query += " FOR UPDATE"
	stale := lock
	stale.data = [][]driver.Value{{int64(1), int64(4), syncMeta, sealed}}
	disabled := lock
	disabled.data = [][]driver.Value{{int64(0), int64(3), syncMeta, nil}}
	rotated := lock
	rotated.data = [][]driver.Value{{int64(1), int64(3), syncMeta, syncEnvelope(t, owner, id, "tuya_cloud", syncSecret)}}
	begin, rollback, commit := step{kind: "begin"}, step{kind: "rollback"}, step{kind: "commit"}
	inventory := step{kind: "query", query: lockInventory, args: []any{id, owner}}
	const masterMeta = `{"device_id":"lamp","dp_codes":["switch_1"]}`
	const childMeta = `{"device_id":"lamp","dp_code":"switch_1"}`
	master := step{kind: "exec", query: insertInventory, args: []any{owner, "Lamp", masterMeta, int64(1), at, id, "lamp", true, nil, nil, at, at}, affected: 51}
	child := step{kind: "exec", query: insertInventory, args: []any{owner, "Lamp", childMeta, int64(1), at, id, "lamp", false, int64(51), "switch_1", at, at}, affected: 52}
	existing := inventory
	existing.data = [][]driver.Value{{int64(51), "lamp", nil, int64(1), nil, int64(1), at, masterMeta}, {int64(52), "lamp", "switch_1", int64(0), int64(51), int64(1), at, childMeta}}
	duplicate := existing
	duplicate.data = append(duplicate.data, existing.data[1])
	changed := existing
	changed.data = [][]driver.Value{existing.data[0], {int64(52), "lamp", "switch_1", int64(0), int64(51), int64(0), at - 1, childMeta}}
	update := step{kind: "exec", query: updateInventory, args: []any{childMeta, int64(1), at, at, int64(52), id, owner}, affected: 1}
	finish := step{kind: "exec", query: finishSyncConnection, args: []any{at, at, at, id, owner, int64(3)}, affected: 1}
	projection, args := connectionProjection(p)
	visible, more := connectionVisibility(p)
	result := step{kind: "query", query: projection + connectionFrom + visible + ` AND c.id IN (?)`, args: append(append(args, more...), id), data: [][]driver.Value{{id, owner, "tuya_cloud", "Home", int64(1), "online", at, at, at, at, syncMeta, nil}}}
	failure := errors.New("hidden-value")
	conflict := changed
	conflict.data = [][]driver.Value{existing.data[0], {int64(52), "lamp", "switch_1", int64(0), int64(51), int64(0), at, childMeta}}
	miss := finish
	miss.affected = 0
	badChild, badCommit := child, commit
	badChild.err, badCommit.err = failure, failure
	for _, tc := range []struct {
		name  string
		steps []step
		want  error
	}{
		{"insert", []step{read, begin, lock, inventory, master, child, finish, result, commit}, nil},
		{"repeat", []step{read, begin, lock, existing, finish, result, commit}, nil},
		{"update", []step{read, begin, lock, changed, update, finish, result, commit}, nil},
		{"concurrent event", []step{read, begin, lock, conflict, rollback}, ErrConnectionChanged},
		{"revision CAS", []step{read, begin, lock, inventory, master, child, miss, rollback}, ErrConnectionChanged},
		{"revision", []step{read, begin, stale, rollback}, ErrConnectionChanged},
		{"disabled", []step{read, begin, disabled, rollback}, ErrConnectionChanged},
		{"rotated", []step{read, begin, rotated, rollback}, ErrConnectionChanged},
		{"duplicate", []step{read, begin, lock, duplicate, rollback}, ErrConnectionSync},
		{"write failed", []step{read, begin, lock, inventory, master, badChild, rollback}, ErrConnectionSync},
		{"commit failed", []step{read, begin, lock, existing, finish, result, badCommit}, ErrConnectionSync},
		{"empty upstream", []step{read, begin, lock, existing, rollback}, ErrConnectionSync},
		{"incomplete", []step{read}, ErrConnectionSync},
		{"canceled", []step{read}, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scriptDB := &syncScript{script: &script{t: t, steps: tc.steps}}
			db := sql.OpenDB(scriptDB)
			defer db.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			transport := syncTransport(func(r *http.Request) (*http.Response, error) {
				deadline, ok := r.Context().Deadline()
				if !ok || time.Until(deadline) > 30*time.Second || r.URL.Scheme != "https" || r.URL.Host != "openapi.tuyaeu.com" || r.Method != "GET" || r.Header.Get("client_id") != "project" || r.Header.Get("sign") == "" {
					t.Fatal("unexpected cloud request")
				}
				var body string
				switch r.URL.Path {
				case "/v1.0/token":
					body = `{"access_token":"synthetic"}`
				case "/v1.0/users/linked/devices":
					body = `[{"id":"lamp","uid":"linked","category":"kg","name":"Lamp"}]`
					if tc.name == "empty upstream" {
						body = `[]`
					}
					if tc.name == "canceled" {
						cancel()
					}
				case "/v1.0/devices/lamp/specifications":
					body = `{"functions":[{"code":"switch_1","type":"Boolean"}]}`
				case "/v1.0/devices/lamp/status":
					body = `[{"code":"switch_1","value":true}]`
					if tc.name == "incomplete" {
						body = `[]`
					}
				default:
					t.Fatal("unexpected request path")
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"result":` + body + `}`))}, nil
			})
			s := ConnectionSync{Store{DB: db}, transport}
			row, err := s.syncConnection(ctx, p, id, func() time.Time { return time.Unix(at, 0) })
			if err != tc.want || len(scriptDB.steps) != 0 || err != nil && row.ID != 0 || err == nil && row.ID != id {
				t.Fatalf("unexpected sync result: %v, %d SQL steps left", err, len(scriptDB.steps))
			}
		})
	}
}

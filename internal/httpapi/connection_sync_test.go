package httpapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionSyncRepository = store.ConnectionSync{}

type stubConnectionSync struct {
	stubConnectionPatch
	calls int
}

func (s *stubConnectionSync) SyncConnection(ctx context.Context, p store.Principal, id int64) (store.ConnectionMetadata, error) {
	if _, ok := ctx.Deadline(); !ok || p != s.p || id != 7 {
		panic("wrong sync scope")
	}
	s.calls++
	return s.row, s.err
}

func TestConnectionManualSync(t *testing.T) {
	const path = "/7/sync"
	const auth = "Bearer view"
	plain, err := newServer("", time.Now, store.Store{})
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, connectionPost(plain, path, "", auth), 404, "217")
	repo := &stubConnectionSync{}
	repo.p = store.Principal{UserID: 8, Role: "admin"}
	now := time.Now()
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, connectionPost(s, path, "", ""), 401, "177")
	checkSessionItemEnvelope(t, connectionPost(s, "/bad/sync", "", auth), 422, "269")
	if repo.calls != 0 {
		t.Fatal("sync before authentication or validation")
	}
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{store.ErrConnectionDisabled, 400, "398"}, {store.ErrConnectionNotFound, 404, "215"}, {store.ErrConnectionChanged, 503, "373"}, {store.ErrConnectionSync, 503, "373"},
	} {
		repo.err = tc.err
		checkSessionItemEnvelope(t, connectionPost(s, path, "", auth), tc.status, tc.code)
	}
	at := now.Unix()
	repo.err = nil
	repo.row = store.ConnectionMetadata{UID: 9, ID: 7, Provider: "tuya_cloud", Enabled: 1, Status: "online", LastSyncedAt: &at, Meta: map[string]json.RawMessage{"access_secret": []byte(`"hidden-value"`)}}
	checkSessionItemEnvelope(t, connectionPost(s, path, "", auth), 500, "332")
	repo.row.UID = 8
	repo.row.LastSyncedAt = nil
	checkSessionItemEnvelope(t, connectionPost(s, path, "", auth), 500, "332")
	repo.row.LastSyncedAt = &at
	for i := 0; i < 2; i++ {
		w := connectionPost(s, path, "", auth)
		checkSessionItemEnvelope(t, w, 200, "000")
		if strings.Contains(w.Body.String(), "hidden-value") || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("unsafe projection")
		}
	}
	checkSessionItemEnvelope(t, connectionPost(s, path, "", auth), 429, "321")
	if repo.calls != 8 {
		t.Fatal("rate limit did not guard sync")
	}
}

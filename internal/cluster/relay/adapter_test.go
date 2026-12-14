package relay_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/relay"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	media "github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const secret = "synthetic-pipe-secret"

type repository struct {
	mode         string
	acquisitions int64
	releases     int
	hub          *ingest.Hub
	accepting    bool
}

func (r *repository) TryAcquireClusterLease(_ context.Context, fn string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	r.acquisitions++
	return &store.ClusterLease{Function: fn, ResourceID: id, OwnerNodeID: node, Holder: holder, Generation: r.acquisitions, ExpiresAt: time.Now().Unix() + ttl}, nil
}

func (r *repository) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	switch r.mode {
	case "expired":
		return nil, errors.New("renewal unavailable")
	case "replaced":
		l.Generation++
	case "holder":
		l.Holder = "other"
	case "owner":
		l.OwnerNodeID = "other"
	}
	l.ExpiresAt = time.Now().Unix() + ttl
	return &l, nil
}

func (r *repository) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
	r.releases++
	if r.accepting || r.hub.Viewers() != 0 {
		return false, errors.New("released before relay stopped")
	}
	return true, nil
}

func connect(t *testing.T, incoming chan<- net.Conn, key string) net.Conn {
	t.Helper()
	client, server := net.Pipe()
	incoming <- server
	if node, err := media.ClientHandshake(client, "client", key); err != nil || node != "node" {
		t.Fatalf("handshake: %q, %v", node, err)
	}
	return client
}

func subscribe(t *testing.T, incoming chan<- net.Conn, want byte) net.Conn {
	t.Helper()
	client := connect(t, incoming, secret)
	for _, id := range []uint32{8, 7} {
		msg, err := media.EncodeFrame(media.TypeSubscribe, uint16(id), media.EncodeSubscribe(id))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Write(msg); err != nil {
			t.Fatal(err)
		}
		if id == 8 {
			if f, err := media.ReadFrame(client); err != nil || f.Type != media.TypeError || string(f.Payload) != media.ErrorNotOwner {
				t.Fatalf("unowned camera: %v, %v", f, err)
			}
		}
	}
	for _, kind := range []uint8{media.TypeState, media.TypeInit, media.TypeFragment} {
		f, err := media.ReadFrame(client)
		if err != nil || f.Type != kind || (kind == media.TypeFragment && f.Payload[len(f.Payload)-1] != want) {
			t.Fatalf("expected frame %d, got %v, %v", kind, f, err)
		}
	}
	return client
}

func feed(t *testing.T, h *ingest.Hub, marker byte) {
	data := []byte("\x00\x00\x00\x08ftyp\x00\x00\x00\x08moov\x00\x00\x00\x08moof\x00\x00\x00\x09mdat")
	if err := h.Feed(h.Generation().ID, append(data, marker)); err != nil {
		t.Fatal(err)
	}
}

func closed(t *testing.T, c net.Conn) {
	t.Helper()
	defer c.Close()
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("peer still receiving data")
	}
}

func TestRequiresAuthenticatedWorker(t *testing.T) {
	accept := func(context.Context, uint32) (net.Conn, error) {
		t.Fatal("transport opened without a grant")
		return nil, nil
	}
	if _, err := relay.New("node", " ", accept); err == nil {
		t.Fatal("accepted blank secret")
	}
	a, err := relay.New("node", secret, accept)
	if err != nil {
		t.Fatal(err)
	}
	l := store.ClusterLease{Function: "ingest", ResourceID: 7, Holder: "worker", OwnerNodeID: "node", Generation: 42, ExpiresAt: time.Now().Unix() + 60}
	if err := a.Run(t.Context(), l, ingest.New(0, 0)); !errors.Is(err, worker.ErrFenced) {
		t.Fatalf("unconfirmed lease: %v", err)
	}
}

func pipeAdapter(t *testing.T, r *repository) (*relay.Adapter, chan net.Conn, error) {
	t.Helper()
	incoming := make(chan net.Conn)
	failure := errors.New("accept failed")
	a, err := relay.New("node", secret, func(ctx context.Context, id uint32) (net.Conn, error) {
		if id != 7 {
			return nil, errors.New("wrong camera")
		}
		r.accepting = true
		defer func() { r.accepting = false }()
		select {
		case c := <-incoming:
			if c == nil {
				return nil, failure
			}
			return c, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return a, incoming, failure
}

func TestRelayWorkerLifecycle(t *testing.T) {
	for _, mode := range []string{"renewed", "expired", "replaced", "owner", "holder", "transport"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := ingest.New(0, 0)
				h.Reset(nil)
				feed(t, h, 1)
				r := &repository{mode: mode, hub: h}
				runner, err := worker.New(r, worker.Config{NodeID: "node", TTL: 4 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				a, incoming, failure := pipeAdapter(t, r)
				var work context.Context
				factory := a.Factory(func(ctx context.Context, l store.ClusterLease) (*ingest.Hub, error) {
					work = ctx
					return h, nil
				})
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				done := make(chan error, 1)
				go func() {
					done <- runner.Run(ctx, worker.Key{Function: "ingest", ResourceID: 7}, runtime.TaskHooks(factory, cancel))
				}()
				bad := connect(t, incoming, "wrong")
				if f, err := media.ReadFrame(bad); err != nil || f.Type != media.TypeError || string(f.Payload) != media.ErrorUnauthorized {
					t.Fatalf("bad secret: %v, %v", f, err)
				}
				closed(t, bad)
				peer := subscribe(t, incoming, 1)
				synctest.Wait()
				if h.Viewers() != 1 {
					t.Fatal("missing viewer")
				}
				stalled, server := net.Pipe()
				incoming <- server // Hold a second peer in the handshake until fenced.
				synctest.Wait()
				want := worker.ErrLeaseLost
				releases := 0
				switch mode {
				case "renewed":
					time.Sleep(5 * time.Second) // Beyond the original acquisition deadline.
					h.Reset(nil)
					feed(t, h, 2)
					synctest.Wait()
					closed(t, peer)
					peer = subscribe(t, incoming, 2)
					want, releases = context.Canceled, 1
					cancel(nil)
				case "expired":
					want = worker.ErrFenced
				case "transport":
					incoming <- nil
					want = failure
				}
				if err := <-done; !errors.Is(err, want) {
					t.Fatalf("worker: %v, want %v", err, want)
				}
				closed(t, peer)
				closed(t, stalled)
				if _, ok := worker.CurrentLease(context.WithoutCancel(work)); ok || r.releases != releases || r.accepting || h.Viewers() != 0 {
					t.Fatalf("cleanup: grant=%v releases=%d accepting=%v viewers=%d", ok, r.releases, r.accepting, h.Viewers())
				}
			})
		})
	}
}

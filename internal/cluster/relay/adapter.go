// Package relay binds an ingest lease to authenticated media relay sessions.
package relay

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	media "github.com/zerolink-m/zerohome-go/internal/media/relay"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Accept transfers one trusted, camera-routed connection to the adapter. It
// must support concurrent cameras and return ctx.Err() promptly on cancellation.
// Relay v1 authenticates the client secret, not the server, and does not encrypt.
type Accept func(context.Context, uint32) (net.Conn, error)

type Adapter struct {
	nodeID, secret string
	accept         Accept
}

func New(nodeID, secret string, accept Accept) (*Adapter, error) {
	if strings.TrimSpace(nodeID) == "" || strings.TrimSpace(secret) == "" || accept == nil {
		return nil, errors.New("invalid cluster relay configuration")
	}
	return &Adapter{nodeID, secret, accept}, nil
}

// Factory supplies RunNode's ingest task. hubs must resolve a dedicated local
// Hub for this acquisition without starting work. Its owner manages resets and
// must not reuse it for another acquisition until this task has joined.
func (a *Adapter) Factory(hubs func(context.Context, store.ClusterLease) (*ingest.Hub, error)) runtime.Factory {
	return func(ctx context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		if _, ok := a.grant(ctx, l); hubs == nil || !ok {
			return nil, errors.New("invalid cluster relay lease or hub provider")
		}
		h, err := hubs(ctx, l)
		if err != nil {
			return nil, err
		}
		if h == nil {
			return nil, errors.New("missing cluster relay hub")
		}
		return func(ctx context.Context) error { return a.Run(ctx, l, h) }, nil
	}
}

func (a *Adapter) grant(ctx context.Context, l store.ClusterLease) (store.ClusterLease, bool) {
	current, ok := worker.CurrentLease(ctx)
	l.ExpiresAt = current.ExpiresAt // only this field may change on renewal
	return current, ok && l == current && l.Function == "ingest" && l.OwnerNodeID == a.nodeID
}

// Run can also share the original worker Start context and Hub with other
// ingest tasks. It closes and joins all peers before rebinding or returning.
func (a *Adapter) Run(ctx context.Context, l store.ClusterLease, hub *ingest.Hub) error {
	if hub == nil || a.accept == nil || ctx.Done() == nil {
		return errors.New("invalid cluster relay task")
	}
	for ctx.Err() == nil {
		current, ok := a.grant(ctx, l)
		if !ok {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return worker.ErrFenced
		}
		gen := hub.Generation()
		server, err := media.NewProducerServer(a.nodeID, l.Holder, a.secret, media.Producer{
			LeaseContext: ctx, Lease: current, Hub: hub, Generation: gen.ID,
		})
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			select {
			case <-gen.Ended: // Reset raced binding. Retry with a fresh grant.
				continue
			default:
				return err
			}
		}
		if err := a.serve(ctx, uint32(l.ResourceID), gen, server); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (a *Adapter) serve(ctx context.Context, id uint32, gen ingest.Generation, server media.SubscriptionServer) error {
	ctx, cancel := context.WithCancel(ctx)
	var peers sync.WaitGroup
	defer peers.Wait()
	defer cancel()
	peers.Go(func() {
		select {
		case <-ctx.Done():
		case <-gen.Ended:
			cancel()
		}
	})
	// Bound even idle and unauthenticated connections, independently of
	// the producer's per-camera subscription budget.
	slots := make(chan struct{}, 32)
	for {
		select {
		case <-ctx.Done():
			return nil
		case slots <- struct{}{}:
		}
		if ctx.Err() != nil {
			return nil
		}
		conn, err := a.accept(ctx, id)
		if err != nil || ctx.Err() != nil {
			if conn != nil {
				_ = conn.Close()
			}
			if err == ctx.Err() {
				return nil
			}
			return err
		}
		if conn == nil {
			return errors.New("cluster relay transport returned nil connection")
		}
		peers.Go(func() {
			defer func() { <-slots }()
			// Authentication and protocol failures affect only this peer.
			_ = server.Serve(ctx, conn)
		})
	}
}

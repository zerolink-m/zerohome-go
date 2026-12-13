package relay

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Producer pins a local ingest worker to the exact Hub generation it started.
// LeaseContext and Lease must come from the same worker.Hooks.Start call. The
// worker fences that context on loss or expiry, including during idle ingest.
// Lease.ExpiresAt is the acquisition deadline, not the renewed expiration.
type Producer struct {
	LeaseContext context.Context
	Lease        store.ClusterLease
	Hub          *ingest.Hub
	Generation   uint64
}

var errNotOwner = errors.New("relay producer no longer owned")

type boundProducer struct {
	lease context.Context
	hub   *ingest.Hub
	gen   ingest.Generation
	slots chan struct{}
}

// NewProducerServer binds a fixed set of producers. Rebuild for a new worker
// or generation; an old connection must never silently follow a replacement.
// The fanout limit per camera spans all connections served by this server.
func NewProducerServer(nodeID, holder, secret string, producers ...Producer) (SubscriptionServer, error) {
	if strings.TrimSpace(nodeID) == "" || strings.TrimSpace(holder) == "" || strings.TrimSpace(secret) == "" || len(producers) == 0 {
		return SubscriptionServer{}, errors.New("invalid relay producer configuration")
	}
	cams := make(map[uint32]*boundProducer, len(producers))
	hubs := make(map[*ingest.Hub]bool, len(producers))
	for _, p := range producers {
		l := p.Lease
		id := uint32(l.ResourceID)
		if l.Function != "ingest" || l.ResourceID <= 0 || l.ResourceID > math.MaxUint32 || l.OwnerNodeID != nodeID ||
			l.Holder != holder || l.Generation <= 0 || l.ExpiresAt <= time.Now().Unix() || p.LeaseContext == nil ||
			p.LeaseContext.Done() == nil || p.Hub == nil || cams[id] != nil || hubs[p.Hub] {
			return SubscriptionServer{}, errNotOwner
		}
		b := &boundProducer{lease: p.LeaseContext, hub: p.Hub, gen: p.Hub.Generation(), slots: make(chan struct{}, defaultRelayChannels)}
		if b.gen.ID != p.Generation || !b.valid() {
			return SubscriptionServer{}, errNotOwner
		}
		cams[id], hubs[p.Hub] = b, true
	}
	return SubscriptionServer{
		NodeID: nodeID, Secret: secret,
		Owns: func(ctx context.Context, id uint32) bool {
			return ctx.Err() == nil && cams[id].valid()
		},
		OpenMedia: func(ctx context.Context, id uint32) (MediaSubscription, MediaSnapshot, error) {
			return cams[id].open(ctx)
		},
	}, nil
}

func (b *boundProducer) valid() bool {
	if b == nil || b.lease.Err() != nil {
		return false
	}
	select {
	case <-b.gen.Ended:
		return false
	default:
		return true
	}
}

func (b *boundProducer) open(ctx context.Context) (MediaSubscription, MediaSnapshot, error) {
	if ctx.Err() != nil || !b.valid() {
		return nil, MediaSnapshot{}, errNotOwner
	}
	select {
	case b.slots <- struct{}{}:
	default:
		return nil, MediaSnapshot{}, errors.New("relay producer full")
	}
	// The Hub atomically queues init and GOP ahead of live segments. Do not
	// separately snapshot or drain it: there is no race-free replay boundary.
	sub, ok := b.hub.SubscribeGeneration(b.gen.ID)
	if !ok {
		<-b.slots
		return nil, MediaSnapshot{}, errNotOwner
	}
	s := &producerSubscription{producer: b, sub: sub}
	s.stop = context.AfterFunc(b.lease, sub.Close)
	if ctx.Err() != nil || !b.valid() {
		s.Close()
		return nil, MediaSnapshot{}, errNotOwner
	}
	if err := sub.Err(); err != nil {
		s.Close()
		return nil, MediaSnapshot{}, err
	}
	return s, MediaSnapshot{}, nil
}

type producerSubscription struct {
	producer *boundProducer
	sub      *ingest.Subscription
	stop     func() bool
	once     sync.Once
}

func (s *producerSubscription) Close() {
	s.once.Do(func() {
		s.stop()
		s.sub.Close()
		<-s.producer.slots
	})
}

func (s *producerSubscription) Next(ctx context.Context) (MediaEvent, error) {
	data, err := s.sub.Next(ctx)
	// Reset can leave old fragments queued, and cancellation can race a read.
	if !s.producer.valid() {
		return MediaEvent{}, &MediaReset{Reason: ErrorNotOwner}
	}
	if errors.Is(err, ingest.ErrOverflow) {
		return MediaEvent{}, &MediaReset{Reason: "overflow"}
	}
	if err != nil {
		return MediaEvent{}, err
	}
	return MediaEvent{Data: data, State: StateOnline}, nil
}

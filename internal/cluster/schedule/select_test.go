package schedule

import (
	"maps"
	"reflect"
	"slices"
	"testing"
)

func TestSelectRunnerOrderAndScope(t *testing.T) {
	// runner.py: FUNCTIONS, _global_function and _reconcile_function.
	enabled := map[string]bool{
		"tuya_events": true, "notify": true, "motion_cleanup": true, "session_cleanup": true,
		"connection_sync": true, "switch_sync": true, "healthcheck": true, "ingest": true, "motion": true,
	}
	ids := []int64{12, 4, 2, 4}
	held := map[string][]int64{"ingest": {4, 99}, "switch_sync": {0}}
	want := []Selection{
		{"ingest", []int64{2, 4, 12}, []int64{2, 12}},
		{"motion", nil, nil},
		{"healthcheck", []int64{0}, []int64{0}},
		{"switch_sync", []int64{0}, nil},
		{"connection_sync", []int64{0}, []int64{0}},
		{"tuya_events", []int64{0}, []int64{0}},
	}
	if got := Select(enabled, map[string][]int64{"ingest": ids, "motion": nil}, held); !reflect.DeepEqual(got, want) {
		t.Fatalf("Select = %#v, want %#v", got, want)
	}
	if !slices.Equal(ids, []int64{12, 4, 2, 4}) {
		t.Fatalf("Select mutated desired IDs: %v", ids)
	}
	// A failed motion selector (absent) is distinct from a known empty set.
	// Disabled capabilities don't get new work even if they have desired IDs.
	delete(enabled, "ingest")
	delete(enabled, "switch_sync")
	if got := Select(enabled, map[string][]int64{"ingest": ids}, held); !reflect.DeepEqual(got, []Selection{want[2], want[4], want[5]}) {
		t.Fatalf("Select with disabled and failed functions = %#v", got)
	}
}

func TestCameraFairShareAndOrphanGrace(t *testing.T) {
	// test_two_nodes_split_fairly: the first peer takes 3 of 5; a second
	// peer can take the rest. A stale/disabled peer does not contribute.
	s := snapshot()
	s.Peers["b"] = Peer{Enabled: true, StartedAt: 50, Heartbeat: 80} // exactly at cutoff
	s.Peers["c"] = Peer{Enabled: true, StartedAt: 50, Heartbeat: 79}
	s.Peers["d"] = Peer{Enabled: false, StartedAt: 50, Heartbeat: 100}
	sel := Selection{"ingest", []int64{1, 2, 3, 4, 5}, []int64{5, 3, 1, 4, 2}}
	first := CameraPlan{Claims: claims(1, 2, 3), UnownedSince: map[int64]int64{4: 100, 5: 100}}
	checkPlan(t, sel, s, first)

	s.Assignments = map[int64]Assignment{1: liveRow("a"), 2: liveRow("a"), 3: liveRow("a")}
	other := s
	other.NodeID, other.Holder = "b", "b-token"
	checkPlan(t, sel, other, CameraPlan{Claims: claims(4, 5), UnownedSince: map[int64]int64{}})

	sel.Missing = []int64{5, 4}
	s.UnownedSince = maps.Clone(first.UnownedSince)
	s.Peers["b"] = Peer{Enabled: true, StartedAt: 50, Heartbeat: 100}
	s.Now = 109
	checkPlan(t, sel, s, CameraPlan{UnownedSince: first.UnownedSince})
	s.Now = 110
	checkPlan(t, sel, s, CameraPlan{Claims: claims(4, 5), UnownedSince: map[int64]int64{}})
	if !maps.Equal(s.UnownedSince, first.UnownedSince) {
		t.Fatalf("PlanCamera mutated observation history: %v", s.UnownedSince)
	}
}

func TestCameraCapsAndSurplus(t *testing.T) {
	// test_zero_capacity_drains_the_node_and_blocks_new_claims and
	// test_lowered_capacity_is_enforced_with_a_peer_that_cannot_select_tasks.
	s := snapshot()
	s.Peers["a"] = Peer{Enabled: true, Capacity: ptr(int64(0)), Heartbeat: 100}
	s.Assignments = map[int64]Assignment{1: liveRow("a"), 2: liveRow("a"), 3: liveRow("b")}
	sel := Selection{"motion", []int64{1, 2, 4}, []int64{4}}
	checkPlan(t, sel, s, CameraPlan{Outgoing: ptr(int64(2)), UnownedSince: map[int64]int64{4: 100}})
	delete(s.Assignments, 2)
	checkPlan(t, sel, s, CameraPlan{Outgoing: ptr(int64(1)), UnownedSince: map[int64]int64{4: 100}})

	// Even a no-longer-wanted lease counts while its worker drains. An
	// expired lease no longer counts; the deadline is exclusive.
	s.Peers["a"] = Peer{Enabled: true, Capacity: ptr(int64(1)), Heartbeat: 100}
	sel = Selection{"motion", []int64{4}, []int64{4}}
	checkPlan(t, sel, s, CameraPlan{UnownedSince: map[int64]int64{4: 100}})
	row := s.Assignments[1]
	row.ExpiresAt = s.Now
	s.Assignments[1] = row
	checkPlan(t, sel, s, CameraPlan{Claims: claims(4), UnownedSince: map[int64]int64{}})

	// Insufficient total capacity: each node can fill its own cap, and not more.
	checkPlan(t, Selection{"motion", []int64{4, 5}, []int64{5, 4}}, s,
		CameraPlan{Claims: claims(4), UnownedSince: map[int64]int64{5: 100}})
}

func TestCameraReservationsOrderAndExpiry(t *testing.T) {
	s := snapshot()
	s.Peers["a"] = Peer{Enabled: true, Capacity: ptr(int64(2)), Heartbeat: 100}
	s.Peers["b"] = Peer{Enabled: true, Capacity: ptr(int64(1)), Heartbeat: 100}
	s.Assignments = map[int64]Assignment{
		7: {Receiver: "a", TransferExpiresAt: 110},
		6: {Receiver: "a", TransferExpiresAt: 110},
		5: {Receiver: "a", TransferExpiresAt: 110},
		4: {Receiver: "b", TransferExpiresAt: 110},
		3: {Receiver: "b", TransferExpiresAt: 100},
	}
	s.UnownedSince = map[int64]int64{4: 95, 8: 90}
	sel := Selection{"ingest", []int64{3, 4, 5, 6, 7}, []int64{3, 4, 5, 7, 6}}
	// Reservation validity is established in resource ID order, limited by
	// projected receiver capacity. Own reservations then win over free IDs.
	checkPlan(t, sel, s, CameraPlan{Claims: claims(5, 6), UnownedSince: map[int64]int64{3: 100, 7: 100}})

	other := s
	other.Peers = maps.Clone(s.Peers)
	delete(other.Peers, "b")
	other.Now = 110
	checkPlan(t, sel, other, CameraPlan{Claims: claims(3, 4), UnownedSince: map[int64]int64{5: 110, 6: 110, 7: 110}})
}

func TestCameraHandoffOrdering(t *testing.T) {
	// test_late_peer_rebalances_ingest_and_motion_without_overlapping_workers:
	// a receiver must heartbeat after starting before asking for work.
	s := snapshot()
	s.Peers["b"] = Peer{Enabled: true, StartedAt: 80, Heartbeat: 100}
	s.Peers["c"] = Peer{Enabled: true, StartedAt: 80, Heartbeat: 100}
	s.Assignments = map[int64]Assignment{
		1: liveRow("b"), 2: liveRow("b"), 3: liveRow("b"), 8: liveRow("c"), 9: liveRow("c"),
	}
	sel := Selection{"ingest", []int64{1, 2, 3, 8, 9}, []int64{9, 8, 3, 2, 1}}
	empty := CameraPlan{UnownedSince: map[int64]int64{}}
	checkPlan(t, sel, s, empty) // local heartbeat has not advanced since start
	s.Peers["a"] = Peer{Enabled: true, StartedAt: 90, Heartbeat: 100}
	checkPlan(t, sel, s, CameraPlan{Request: ptr(int64(3)), UnownedSince: empty.UnownedSince})
	s.Assignments[10] = liveRow("c")
	sel.Wanted = append(sel.Wanted, 10)
	sel.Missing = append(sel.Missing, 10)
	checkPlan(t, sel, s, CameraPlan{Request: ptr(int64(10)), UnownedSince: empty.UnownedSince})

	// Any outstanding reservation blocks new requests. A donor offers the
	// lowest reserved live ID held by this process, before any cap-driven drain.
	for _, id := range []int64{2, 3, 8} {
		row := s.Assignments[id]
		row.Receiver, row.TransferExpiresAt = "a", 120
		s.Assignments[id] = row
	}
	checkPlan(t, sel, s, empty)
	s.NodeID, s.Holder = "b", "b-token"
	s.Peers["b"] = Peer{Enabled: true, Capacity: ptr(int64(0)), Heartbeat: 100}
	sel.Missing = []int64{8, 9, 10}
	checkPlan(t, sel, s, CameraPlan{Outgoing: ptr(int64(2)), UnownedSince: empty.UnownedSince})
}

func TestCameraProcessAndEligibility(t *testing.T) {
	s := snapshot()
	s.Peers["a"] = Peer{Enabled: true, Capacity: ptr(int64(0)), Heartbeat: 100}
	s.Assignments = map[int64]Assignment{
		1: {Owner: "a", ExpiresAt: 200, Holder: ptr("other-process")},
		2: liveRow("a"),
		3: {Owner: "a", ExpiresAt: 200},
	}
	s.UnownedSince = map[int64]int64{1: 80, 5: 80}
	sel := Selection{"motion", []int64{1, 2, 3, 4}, []int64{3, 2, 1, 4}}
	// A live recoverable assignment already counted against capacity. Another
	// process with the same node ID is neither adopted nor drained.
	checkPlan(t, sel, s, CameraPlan{
		Claims:   []Claim{{ResourceID: 2, Adopt: true}, {ResourceID: 3, Adopt: true}},
		Outgoing: ptr(int64(3)), UnownedSince: map[int64]int64{4: 100},
	})
	s.Peers["a"] = Peer{Enabled: false, Heartbeat: 100}
	checkPlan(t, sel, s, CameraPlan{UnownedSince: map[int64]int64{1: 80}})
}

func snapshot() CameraSnapshot {
	return CameraSnapshot{
		NodeID: "a", Holder: "a-token", Now: 100, RenewInterval: 10, HeartbeatInterval: 10,
		Peers: map[string]Peer{"a": {Enabled: true, StartedAt: 100, Heartbeat: 100}},
	}
}

func liveRow(node string) Assignment {
	return Assignment{Owner: node, ExpiresAt: 200, Holder: ptr(node + "-token")}
}

func ptr[T any](v T) *T { return &v }

func claims(ids ...int64) []Claim {
	out := make([]Claim, 0, len(ids))
	for _, id := range ids {
		out = append(out, Claim{ResourceID: id})
	}
	return out
}

func checkPlan(t *testing.T, sel Selection, s CameraSnapshot, want CameraPlan) {
	t.Helper()
	before := slices.Clone(sel.Missing)
	for range 10 { // map iteration order cannot affect outcomes
		got := PlanCamera(sel, s)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("PlanCamera = {claims:%v outgoing:%v request:%v unowned:%v}, want {claims:%v outgoing:%v request:%v unowned:%v}",
				got.Claims, optional(got.Outgoing), optional(got.Request), got.UnownedSince,
				want.Claims, optional(want.Outgoing), optional(want.Request), want.UnownedSince)
		}
	}
	if !slices.Equal(sel.Missing, before) {
		t.Fatalf("PlanCamera mutated missing IDs: %v", sel.Missing)
	}
}

func optional(id *int64) any {
	if id == nil {
		return nil
	}
	return *id
}

// Package schedule selects cluster work from caller-supplied snapshots. It does
// not read configuration, mutate assignments, or manage leases or workers.
// Policy follows ZeroHome Python revision 2d9667fa5862e34a8cf7240a017bc40a61cc5a61.
package schedule

import (
	"cmp"
	"maps"
	"slices"
)

const GlobalResourceID int64 = 0

var functions = [...]string{"ingest", "motion", "healthcheck", "switch_sync", "connection_sync", "tuya_events"}

// Supported reports whether Select schedules this function.
func Supported(function string) bool { return slices.Contains(functions[:], function) }

// Selection is the known desired work and the subset not locally held, both
// ordered by resource ID. No selection is emitted for a disabled function or
// a camera selector that failed, rather than treating failure as empty work.
type Selection struct {
	Function        string
	Wanted, Missing []int64
}

// Select follows runner.py's reconcile order. enabled contains effective local
// capabilities. cameraIDs has an entry for each successful camera selector
// (a nil or empty slice means success with no work). held is the caller's local
// snapshot after lease reconciliation. Global functions want only resource 0;
// capacity policy applies only to cameras. Cleanup and notify are not selected.
func Select(enabled map[string]bool, cameraIDs, held map[string][]int64) []Selection {
	var selections []Selection
	for _, function := range functions {
		if !enabled[function] {
			continue
		}
		wanted := []int64{GlobalResourceID}
		if isCamera(function) {
			ids, ok := cameraIDs[function]
			if !ok {
				continue
			}
			wanted = slices.Clone(ids)
			slices.Sort(wanted)
			wanted = slices.Compact(wanted)
		}
		local := idSet(held[function])
		sel := Selection{Function: function, Wanted: wanted}
		for _, id := range wanted {
			if !local[id] {
				sel.Missing = append(sel.Missing, id)
			}
		}
		selections = append(selections, sel)
	}
	return selections
}

func isCamera(function string) bool { return function == "ingest" || function == "motion" }

func idSet(ids []int64) map[int64]bool {
	set := make(map[int64]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set
}

// Peer is a node's effective capability and capacity for the function being
// planned. A nil capacity means no configured cap (the pass uses wanted count).
type Peer struct {
	Enabled   bool
	Capacity  *int64
	StartedAt int64
	Heartbeat int64
}

// Assignment is the input state of a single resource. An empty Owner or
// Receiver denotes absence. Nil Holder denotes a legacy row with no token.
type Assignment struct {
	Owner, Receiver              string
	ExpiresAt, TransferExpiresAt int64
	Holder                       *string
}

// CameraSnapshot is for a single camera function. ID maps are keyed by resource
// ID. All times are Unix seconds and intervals are positive whole seconds.
// UnownedSince is the local scheduler's observation history, not lease state.
type CameraSnapshot struct {
	NodeID, Holder                        string
	Now, RenewInterval, HeartbeatInterval int64
	Peers                                 map[string]Peer
	Assignments                           map[int64]Assignment
	UnownedSince                          map[int64]int64
}

// Claim is a candidate for acquisition, or for adoption of a live assignment
// from a previous pass. Neither form grants ownership.
type Claim struct {
	ResourceID int64
	Adopt      bool
}

// CameraPlan contains decisions in pinned reconcile order. Outgoing identifies
// work to drain; Request identifies work to reserve for the local node. Neither
// authorizes a worker or assignment change. UnownedSince is the next observation
// history if the plan takes effect; it never aliases the input.
type CameraPlan struct {
	Claims       []Claim
	Outgoing     *int64
	Request      *int64
	UnownedSince map[int64]int64
}

// PlanCamera models rebalance.py's selection within one locked pass, assuming
// its proposed claims succeed. A runtime must validate and apply the decisions
// atomically against the same snapshot before acting on them.
func PlanCamera(sel Selection, s CameraSnapshot) CameraPlan {
	if !isCamera(sel.Function) {
		return CameraPlan{}
	}
	wanted := idSet(sel.Wanted)
	plan := CameraPlan{UnownedSince: make(map[int64]int64)}
	for id, since := range s.UnownedSince {
		if wanted[id] {
			plan.UnownedSince[id] = since
		}
	}

	limits := make(map[string]int64)
	demand := int64(len(wanted))
	for id, peer := range s.Peers {
		if !peer.Enabled || peer.Heartbeat < s.Now-2*s.HeartbeatInterval {
			continue
		}
		limits[id] = demand
		if peer.Capacity != nil {
			limits[id] = *peer.Capacity
		}
	}
	limit, eligible := limits[s.NodeID]
	if !eligible {
		return plan
	}

	ids := slices.Sorted(maps.Keys(s.Assignments))
	live := make(map[int64]Assignment)
	actual := make(map[string]int64)
	for id, row := range s.Assignments {
		if row.Owner != "" && row.ExpiresAt > s.Now {
			live[id] = row
			actual[row.Owner]++ // even live work no longer wanted occupies capacity
		}
	}
	projected := maps.Clone(actual)
	reserved := make(map[int64]string)
	for _, id := range ids {
		row := s.Assignments[id]
		receiver := row.Receiver
		cap, ok := limits[receiver]
		if !wanted[id] || receiver == "" || !ok || row.TransferExpiresAt == 0 ||
			row.TransferExpiresAt <= s.Now || projected[receiver] >= cap {
			continue
		}
		reserved[id] = receiver
		projected[receiver]++
		if _, ok := live[id]; ok {
			projected[row.Owner]--
		}
	}

	share := fairShare(limits, demand)
	missing := slices.Clone(sel.Missing)
	slices.SortFunc(missing, func(a, b int64) int {
		if (reserved[a] == s.NodeID) != (reserved[b] == s.NodeID) {
			if reserved[a] == s.NodeID {
				return -1
			}
			return 1
		}
		return cmp.Compare(a, b)
	})
	acquired := make(map[int64]bool)
	for _, id := range slices.Compact(missing) {
		if !wanted[id] {
			continue
		}
		receiver := reserved[id]
		if row, ok := live[id]; ok {
			delete(plan.UnownedSince, id)
			if row.Owner == s.NodeID && (row.Holder == nil || *row.Holder == s.Holder) && receiver == "" {
				plan.Claims = append(plan.Claims, Claim{ResourceID: id, Adopt: true})
				// A legacy adoption takes the process token before outgoing is selected.
				row.Holder = &s.Holder
				live[id] = row
			}
			continue
		}
		if receiver != "" && receiver != s.NodeID {
			delete(plan.UnownedSince, id)
			continue
		}
		since, seen := plan.UnownedSince[id]
		if !seen {
			since = s.Now
			plan.UnownedSince[id] = since
		}
		if actual[s.NodeID] >= limit {
			continue
		}
		if receiver == "" {
			if projected[s.NodeID] >= limit || (projected[s.NodeID] >= share && s.Now-since < s.RenewInterval) {
				continue
			}
			projected[s.NodeID]++
		}
		plan.Claims = append(plan.Claims, Claim{ResourceID: id})
		acquired[id] = true
		actual[s.NodeID]++
		delete(reserved, id)
		delete(plan.UnownedSince, id)
	}

	for _, id := range ids {
		if _, ok := reserved[id]; ok && ownedBy(live[id], s) {
			plan.Outgoing = &id
			break
		}
	}

	local := s.Peers[s.NodeID]
	stable := s.Now-local.StartedAt >= s.HeartbeatInterval && local.Heartbeat > local.StartedAt
	if len(reserved) == 0 && stable && actual[s.NodeID] < min(limit, share) && allAccountedFor(wanted, live, acquired) {
		var largest int64
		for _, id := range ids {
			row, ok := live[id]
			cap, eligible := limits[row.Owner]
			if !ok || !wanted[id] || !eligible || row.Owner == s.NodeID || row.Holder == nil ||
				(projected[row.Owner] <= projected[s.NodeID]+1 && actual[row.Owner] <= cap) {
				continue
			}
			if plan.Request == nil || projected[row.Owner] >= largest { // ties favor the largest ID
				largest = projected[row.Owner]
				plan.Request = &id
			}
		}
	}

	if plan.Outgoing == nil && local.Capacity != nil && actual[s.NodeID] > limit {
		for _, id := range slices.Backward(ids) {
			if ownedBy(live[id], s) {
				plan.Outgoing = &id
				break
			}
		}
	}
	return plan
}

func allAccountedFor(wanted map[int64]bool, live map[int64]Assignment, acquired map[int64]bool) bool {
	for id := range wanted {
		if _, ok := live[id]; !ok && !acquired[id] {
			return false
		}
	}
	return true
}

func ownedBy(row Assignment, s CameraSnapshot) bool {
	return row.Owner == s.NodeID && row.Holder != nil && *row.Holder == s.Holder
}

// fairShare returns the smallest common ceiling that fits the demand after
// individual caps, or the largest cap when the total capacity cannot fit it.
func fairShare(limits map[string]int64, demand int64) int64 {
	var high int64
	for _, limit := range limits {
		high = max(high, limit)
	}
	low, high := int64(0), min(demand, high)
	for low < high {
		share := low + (high-low)/2
		remaining := demand
		for _, limit := range limits {
			remaining -= min(limit, share)
			if remaining <= 0 {
				break
			}
		}
		if remaining > 0 {
			low = share + 1
		} else {
			high = share
		}
	}
	return low
}

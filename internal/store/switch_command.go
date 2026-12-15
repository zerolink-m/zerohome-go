package store

import (
	"context"
	"math"
	"net/netip"
	"strings"
	"time"
)

const ErrSwitchUnconfirmed Error = "switch command not confirmed"

// SwitchCommander is an independently provisioned binding, never built from
// the request or the switches table. Set must honor cancellation and report
// the observed DPS 1 value, not just acceptance of the command. No database
// credentials or network destinations are passed to the callback.
type SwitchCommander struct {
	SwitchID, OwnerID int64
	DeviceID          string
	IP                netip.Addr
	Set               func(ctx context.Context, state int64) (observed int64, confirmed bool, err error)
}

func (c SwitchCommander) Valid() bool {
	return c.Set != nil && c.SwitchID > 0 && c.SwitchID <= math.MaxInt32 && c.OwnerID > 0 &&
		c.IP.Zone() == "" && c.IP.Unmap().IsGlobalUnicast() && len(c.DeviceID) > 0 && len(c.DeviceID) <= 64 &&
		strings.IndexFunc(c.DeviceID, func(r rune) bool { return r < '!' || r > '~' }) < 0
}

// CommandSwitch returns the confirmation time only after the observation is
// committed. The caller records best-effort activity separately on success.
func (s Store) CommandSwitch(ctx context.Context, p Principal, id, state int64, c SwitchCommander) (time.Time, error) {
	return s.commandSwitch(ctx, p, id, state, c, time.Now)
}

func (s Store) commandSwitch(ctx context.Context, p Principal, id, state int64, c SwitchCommander, now func() time.Time) (time.Time, error) {
	if p.SessionID <= 0 {
		return time.Time{}, ErrTokenInvalid
	}
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return time.Time{}, ErrForbidden
	}
	if !c.Valid() || id != c.SwitchID || p.Role != "admin" && p.UserID != c.OwnerID {
		return time.Time{}, ErrSwitchNotFound
	}
	if state != 0 && state != 1 {
		return time.Time{}, ErrSwitchUnconfirmed
	}
	if s.DB == nil {
		return time.Time{}, ErrNoDB
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	args := []any{p.SessionID, p.UserID, p.Role, id}
	before, err := scanOutlet(s.DB.QueryRowContext(ctx, refreshOutlet+`)`, args...), now)
	if err != nil {
		return time.Time{}, err
	}
	m, err := outletMetadata([]byte(before.metadata))
	ip, parseErr := netip.ParseAddr(m.IP)
	if err != nil || parseErr != nil || before.owner != c.OwnerID || m.DeviceID != c.DeviceID || ip != c.IP || m.Version != "3.3" || len(m.LocalKey) != 16 {
		return time.Time{}, ErrSwitchNotFound
	}
	// Do not issue an action already known to lose the observation timestamp fence.
	if now().Unix() <= before.observed {
		return time.Time{}, ErrSwitchObservationStale
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	observed, confirmed, err := c.Set(ctx, state)
	at := now()
	if err != nil || !confirmed || observed != state || ctx.Err() != nil {
		return time.Time{}, ErrSwitchUnconfirmed
	}
	if err := s.persistOutlet(ctx, args, id, before, observed, at.Unix(), now); err != nil {
		return time.Time{}, err
	}
	return at, nil
}

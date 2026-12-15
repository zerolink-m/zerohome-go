package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type switchCommandRepository interface {
	switchUseRecorder
	CommandSwitch(context.Context, store.Principal, int64, int64, store.SwitchCommander) (time.Time, error)
}

type switchControl struct {
	repo      switchCommandRepository
	commander store.SwitchCommander
	mu        sync.Mutex
}

// NewWithAccountsAndSwitchCommander opts an ordinary account server into
// session-only command dispatch for one independently bound outlet.
func NewWithAccountsAndSwitchCommander(version string, repo SessionRepository, config AuthConfig, commander store.SwitchCommander) (http.Handler, error) {
	storage, ok := repo.(switchCommandRepository)
	if !ok || !commander.Valid() {
		return nil, errors.New("switch control requires storage and a bound commander")
	}
	s, err := newAccountServer(version, repo, config, MediaConfig{})
	if err != nil {
		return nil, err
	}
	s.switchControl = &switchControl{repo: storage, commander: commander}
	return ordinaryServer(s, nil)
}

func (s *server) commandSwitch(r *http.Request, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
	}
	id, err := strconv.ParseInt(rawID, 10, 32)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != rawID {
		return result, s.sessionError("269", "Invalid switch id", nil)
	}
	state, err := s.readSwitchCommand(r)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if p.SessionID <= 0 || p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	control := s.switchControl
	if id != control.commander.SwitchID || p.Role != "admin" && p.UserID != control.commander.OwnerID {
		return result, s.sessionError("215", "Устройство не найдено", nil)
	}
	// Never overlap two side effects against the same binding, even before
	// the first confirmation reaches the observation timestamp fence.
	if !control.mu.TryLock() {
		return result, s.sessionError("363", "Switch command in progress", nil)
	}
	defer control.mu.Unlock()
	at, err := control.repo.CommandSwitch(ctx, p, id, state, control.commander)
	switch {
	case errors.Is(err, store.ErrSwitchNotFound), errors.Is(err, store.ErrForbidden):
		return result, s.sessionError("215", "Устройство не найдено", nil)
	case errors.Is(err, store.ErrTokenExpired):
		return result, s.sessionError("170", "Сессия истекла", nil)
	case errors.Is(err, store.ErrTokenInvalid):
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, store.ErrSwitchUnconfirmed), errors.Is(err, store.ErrSwitchObservationStale):
		return result, s.sessionError("363", "Switch state not confirmed", nil)
	case err != nil || at.Unix() <= 0:
		return result, s.sessionFailure("commit switch state")
	}
	recordDeviceActivity(ctx, "switch used", control.repo.RecordSwitchUsed, id, p, at)
	return cursedapi.Result{Code: "SUCCESS", Data: object{"state": object{"state": state, "state_updated_at": at.Unix()}}}, nil
}

func (s *server) readSwitchCommand(r *http.Request) (int64, error) {
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		// The shared parser's error data can echo query or header values.
		var invalid *cursedapi.Error
		if errors.As(err, &invalid) {
			return 0, &cursedapi.Error{Name: invalid.Name, Detail: invalid.Detail}
		}
		return 0, s.sessionError("063", "Invalid JSON body", nil)
	}
	props, ok := data["state"].(object)
	if ok && len(data) == 1 && len(props) == 1 {
		if n, ok := props["state"].(json.Number); ok {
			if state, err := n.Int64(); err == nil && (state == 0 || state == 1) {
				return state, nil
			}
		}
	}
	return 0, s.sessionError("269", "Expected only data.state.state with integer 0 or 1", nil)
}

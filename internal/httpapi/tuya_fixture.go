package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	tuyaFixturePrefix  = "/v1/fixtures/tuya/switches/"
	tuyaFixtureStatus  = "/v1.0/devices/synthetic-switch/status"
	tuyaFixtureCommand = "/v1.0/devices/synthetic-switch/commands"
	tuyaFixtureDP      = "switch_1"
)

// tuyaFixture binds one logical switch ID to a fixed synthetic device and DP.
// authorize checks current access to that ID (zero principal means an already
// verified, current share for exactly that switch). Neither auth nor database
// records can supply provider metadata, credentials, or destinations.
type tuyaFixture struct {
	path                  string
	switchID              int64
	client                *tuya.Client
	authorize             func(context.Context, store.Principal, int64) error
	readLimit, writeLimit pointLimiter
}

// newTuyaFixture is for test injection only. upstream is an in-process fake
// provider; the client cannot dial anything, even when sent a redirect. The
// regional origin is required by the signer/client API but is never contacted.
func newTuyaFixture(switchID int64, upstream http.Handler, authorize func(context.Context, store.Principal, int64) error) (*tuyaFixture, error) {
	if switchID <= 0 || upstream == nil || authorize == nil {
		return nil, errors.New("invalid synthetic Tuya fixture")
	}
	client, err := tuya.NewClient(tuya.ClientConfig{
		Endpoint: "eu", AccessID: "synthetic-access-id", AccessSecret: "synthetic-access-secret",
	}, tuyaFixtureTransport{upstream})
	if err != nil {
		return nil, err
	}
	return &tuyaFixture{
		path:     tuyaFixturePrefix + strconv.FormatInt(switchID, 10) + "/state",
		switchID: switchID, client: client, authorize: authorize,
	}, nil
}

type tuyaFixtureTransport struct{ handler http.Handler }

func (t tuyaFixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	local := req.Clone(req.Context())
	local.URL.Host, local.Host = "tuya-fixture.invalid", "tuya-fixture.invalid"
	local.RequestURI = local.URL.RequestURI()
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, local)
	return w.Result(), nil
}

func (s *server) serveTuyaFixture(w http.ResponseWriter, r *http.Request, fixture *tuyaFixture) bool {
	if fixture == nil || fixture.client == nil || fixture.authorize == nil ||
		r.URL.EscapedPath() != fixture.path || (r.Method != http.MethodGet && r.Method != http.MethodPost) {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	now := s.now()
	limit, capacity, refill := &fixture.readLimit, 60.0, 1.0
	if r.Method == http.MethodPost {
		limit, capacity, refill = &fixture.writeLimit, 30, 0.5
	}
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		headers := w.Header()
		if info, ok := r.Context().Value(requestKey{}).(requestInfo); ok {
			headers = info.overrides
		}
		writeLimitHeaders(headers, now, remaining, retry, capacity, refill)
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("321", "Too many requests", nil))
		return true
	}
	result, err := s.runTuyaFixture(r, fixture, now)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) runTuyaFixture(r *http.Request, fixture *tuyaFixture, now time.Time) (cursedapi.Result, error) {
	result := cursedapi.Result{Code: "SUCCESS"}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	principal, err := s.authorizeTuyaFixture(ctx, r, fixture.switchID, now)
	if err != nil {
		return result, err
	}
	if err := fixture.authorize(ctx, principal, fixture.switchID); err != nil {
		if errors.Is(err, store.ErrSwitchNotFound) || errors.Is(err, store.ErrForbidden) {
			return result, s.sessionError("215", "Устройство не найдено", nil)
		}
		return result, s.sessionFailure("authorize synthetic Tuya switch")
	}

	var state int64
	if r.Method == http.MethodPost {
		state, err = s.readTuyaFixtureCommand(r)
		if err != nil {
			return result, err
		}
		body := tuya.Object{{Key: "commands", Value: []any{tuya.Object{
			{Key: "code", Value: tuyaFixtureDP}, {Key: "value", Value: state == 1},
		}}}}
		var reply json.RawMessage
		reply, err = fixture.client.Do(ctx, http.MethodPost, tuyaFixtureCommand, nil, body)
		var accepted bool
		if err == nil && (json.Unmarshal(reply, &accepted) != nil || !accepted) {
			err = tuya.ErrInvalidResponse
		}
	} else {
		var reply json.RawMessage
		reply, err = fixture.client.Do(ctx, http.MethodGet, tuyaFixtureStatus, nil, nil)
		if err == nil {
			state, err = tuyaFixtureReadState(reply)
		}
	}
	if err != nil {
		return result, s.sessionError("363", "Synthetic Tuya provider unavailable", nil)
	}

	acknowledgedAt := s.now()
	if r.Method == http.MethodPost {
		if recorder, ok := s.sessions.(switchUseRecorder); ok {
			recordDeviceActivity(ctx, "switch used", recorder.RecordSwitchUsed, fixture.switchID, principal, acknowledgedAt)
		}
	}
	// GET observes the in-process provider, unlike the pinned app's stored
	// metadata read. The fixture never persists switch state or configuration.
	result.Data = object{"state": object{"state": state, "state_updated_at": acknowledgedAt.Unix()}}
	return result, nil
}

func (s *server) authorizeTuyaFixture(ctx context.Context, r *http.Request, id int64, now time.Time) (store.Principal, error) {
	raw, query := recordingCredential(r)
	if raw == "" {
		return store.Principal{}, s.sessionError("177", "Токен отсутствует", nil)
	}
	if s.sessions == nil {
		return store.Principal{}, s.sessionFailure("authorize synthetic Tuya switch")
	}
	p, err := s.authenticateRecordingSession(ctx, r.UserAgent(), raw, query, now)
	if err != nil || p.UserID > 0 {
		return p, err
	}
	repo, _ := s.sessions.(ShareAccessRepository)
	_, err = s.authConfig.AuthorizeShareAccess(ctx, repo, raw, query,
		store.ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: id}, now)
	switch {
	case err == nil:
		return p, nil
	case errors.Is(err, ErrShareTokenExpired):
		err = s.sessionError("170", "Токен истёк", nil)
	case errors.Is(err, ErrShareTokenInvalid), errors.Is(err, ErrShareScopeMismatch),
		errors.Is(err, store.ErrShareNotFound), errors.Is(err, store.ErrShareInvalidScope):
		err = s.sessionError("167", "Токен невалиден или отозван", nil)
	default:
		err = s.sessionFailure("check synthetic Tuya switch share")
	}
	return store.Principal{}, err
}

func (s *server) readTuyaFixtureCommand(r *http.Request) (int64, error) {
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

func tuyaFixtureReadState(reply json.RawMessage) (int64, error) {
	var values []struct {
		Code  string          `json:"code"`
		Value json.RawMessage `json:"value"`
	}
	if json.Unmarshal(reply, &values) != nil {
		return 0, tuya.ErrInvalidResponse
	}
	var state *bool
	for _, v := range values {
		if v.Code == tuyaFixtureDP {
			if state != nil || json.Unmarshal(v.Value, &state) != nil || state == nil {
				return 0, tuya.ErrInvalidResponse
			}
		}
	}
	if state == nil {
		return 0, tuya.ErrInvalidResponse
	}
	if *state {
		return 1, nil
	}
	return 0, nil
}

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/onvif"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type ptzFixtureClient interface {
	GetProfiles(context.Context) ([]onvif.Profile, error)
	GetStatus(context.Context, string) (onvif.Position, error)
	AbsoluteMove(context.Context, string, onvif.Position) error
}

var _ ptzFixtureClient = (*onvif.Client)(nil)

// ptzFixture binds a trusted, synthetic ONVIF client to one camera ID. No
// endpoint, credentials or profile tokens are taken from the HTTP request or
// the camera repository. A zero principal denotes an already verified stream
// share for this ID. authorize checks current visibility/availability (including
// connection invitations for sessions) and returns whether PTZ is configured.
// For an unavailable or invisible camera it returns store.ErrCameraNotFound.
type ptzFixture struct {
	cameraID  int64
	client    ptzFixtureClient
	authorize func(context.Context, store.Principal, int64) (bool, error)
	moveLimit pointLimiter
}

// registerPTZFixtureCodes is required only on a server with the fixture injected.
func (s *server) registerPTZFixtureCodes() error {
	for _, code := range []struct{ name, number, detail string }{
		{"PTZ_NOT_CONFIGURED", string(onvif.ErrPTZNotConfigured), "PTZ control is not configured for this camera."},
		{"ONVIF_CAMERA_AUTH_REJECTED", string(onvif.ErrAuthRejected), "The camera rejected ONVIF authentication or locked the account."},
		{"ONVIF_CAMERA_TIMEOUT", string(onvif.ErrTimeout), "The camera did not respond to the ONVIF request in time."},
	} {
		if _, err := s.api.Profile.Register(code.name, code.number, code.detail, http.StatusConflict); err != nil {
			return err
		}
	}
	return nil
}

func (s *server) servePTZFixture(w http.ResponseWriter, r *http.Request, fixture *ptzFixture) bool {
	if fixture == nil || fixture.cameraID <= 0 || fixture.client == nil || fixture.authorize == nil ||
		(r.Method != http.MethodGet && r.Method != http.MethodPost) {
		return false
	}
	path, prefix := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	rawID, suffix := strings.CutSuffix(path, "/ptz")
	if !prefix || !suffix || rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}

	w.Header().Set("Cache-Control", "private, no-store")
	now := s.now()
	limit, capacity, refill := &s.cameraReadLimit, 60.0, 1.0
	if r.Method == http.MethodPost {
		limit, capacity, refill = &fixture.moveLimit, 15, 0.25
	}
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		headers := w.Header()
		if info, ok := r.Context().Value(requestKey{}).(requestInfo); ok {
			headers = info.overrides
		}
		writeLimitHeaders(headers, now, remaining, retry, capacity, refill)
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil))
		return true
	}
	result, err := s.runPTZFixture(r, fixture, rawID)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) runPTZFixture(r *http.Request, fixture *ptzFixture, rawID string) (cursedapi.Result, error) {
	result := cursedapi.Result{Code: "SUCCESS"}
	var command ptzFixtureCommand
	if r.Method == http.MethodPost {
		var err error
		command, err = s.readPTZFixtureCommand(r)
		if err != nil {
			return result, err
		}
	}
	path := object{}
	id := parseItemPathInt(path, "id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	raw, query := recordingCredential(r)
	// Identical credential and stream-share scope rules for HLS and PTZ.
	principal, err := s.authorizeLocalHLSCredential(r.WithContext(ctx), id, raw, query)
	if err != nil {
		return result, err
	}
	if id != fixture.cameraID {
		return result, s.sessionError("215", "Camera not found", nil)
	}
	configured, err := fixture.authorize(ctx, principal, id)
	switch {
	case errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrForbidden):
		return result, s.sessionError("215", "Camera not found", nil)
	case err != nil:
		return result, s.sessionFailure("authorize PTZ fixture")
	case !configured:
		return result, s.ptzFixtureError(onvif.ErrPTZNotConfigured)
	case ctx.Err() != nil:
		return result, s.ptzFixtureError(ctx.Err())
	}

	profiles, err := fixture.client.GetProfiles(ctx)
	if err != nil {
		return result, s.ptzFixtureError(err)
	}
	// The pinned app never searches later profiles for PTZ support.
	if len(profiles) == 0 || profiles[0].PTZConfigurationToken == "" {
		return result, s.ptzFixtureError(onvif.ErrPTZNotConfigured)
	}
	token := profiles[0].Token
	if token == "" {
		return result, s.ptzFixtureError(onvif.ErrUnavailable)
	}
	position, err := fixture.client.GetStatus(ctx, token)
	if err != nil {
		return result, s.ptzFixtureError(err)
	}
	if !ptzFinite(position.Pan) || !ptzFinite(position.Tilt) || !ptzFinite(position.Zoom) {
		return result, s.ptzFixtureError(onvif.ErrUnavailable)
	}
	if r.Method == http.MethodGet {
		result.Data = object{"ptz": object{"pan": position.Pan, "tilt": position.Tilt, "zoom": position.Zoom}}
		return result, nil
	}

	// The synthetic fixture uses normalized ranges, not discovered ranges for
	// real devices. Read the current position even for a fully specified command,
	// as in the pinned app, and validate both supplied and inherited axes.
	for _, axis := range []struct {
		name     string
		current  *float64
		provided *float64
		min      float64
	}{
		{"pan", &position.Pan, command.pan, -1},
		{"tilt", &position.Tilt, command.tilt, -1},
		{"zoom", &position.Zoom, command.zoom, 0},
	} {
		if axis.provided != nil {
			*axis.current = *axis.provided
		}
		if *axis.current < axis.min || *axis.current > 1 {
			return result, s.sessionError("059", fmt.Sprintf("%s вне диапазона [%g,1], поддерживаемого камерой", axis.name, axis.min), nil)
		}
	}
	if err := ctx.Err(); err != nil {
		return result, s.ptzFixtureError(err)
	}
	if err := fixture.client.AbsoluteMove(ctx, token, position); err != nil {
		return result, s.ptzFixtureError(err)
	}
	if recorder, ok := s.sessions.(cameraUseRecorder); ok {
		recordDeviceActivity(ctx, "camera used", recorder.RecordCameraUsed, id, principal, s.now())
	}
	// Echo the command, not the resolved position.
	result.Data = object{"ptz": object{"id": id, "pan": command.pan, "tilt": command.tilt, "zoom": command.zoom}}
	return result, nil
}

func (s *server) ptzFixtureError(err error) error {
	for _, code := range []onvif.ErrorCode{onvif.ErrBadRequest, onvif.ErrPTZNotConfigured, onvif.ErrAuthRejected, onvif.ErrTimeout} {
		if errors.Is(err, code) || code == onvif.ErrTimeout && errors.Is(err, context.DeadlineExceeded) {
			return s.sessionError(string(code), code.Error(), nil)
		}
	}
	return s.sessionError(string(onvif.ErrUnavailable), onvif.ErrUnavailable.Error(), nil)
}

type ptzFixtureCommand struct{ pan, tilt, zoom *float64 }

func (s *server) readPTZFixtureCommand(r *http.Request) (ptzFixtureCommand, error) {
	var cmd ptzFixtureCommand
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return cmd, err
	}
	raw, present := data["ptz"]
	if !present {
		return cmd, s.authFieldError(invalidFields, "ptz", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return cmd, s.authFieldError(invalidFields, "ptz", typeError("object", raw))
	}
	axes := map[string]**float64{"pan": &cmd.pan, "tilt": &cmd.tilt, "zoom": &cmd.zoom}
	fields := object{}
	for key, value := range props {
		axis, ok := axes[key]
		if !ok {
			fields[key] = object{"error": "unknown field", "unknown": true}
			continue
		}
		if value == nil {
			continue
		}
		n, ok := ptzFixtureNumber(value)
		if !ok {
			fields[key] = object{"error": "must be a finite number", "type": "float", "actual_type": authJSONType(value)}
			continue
		}
		*axis = &n
	}
	if len(fields) == 0 && cmd.pan == nil && cmd.tilt == nil && cmd.zoom == nil {
		fields["data"] = object{"error": "Value error, Хотя бы одно из полей pan/tilt/zoom должно быть задано"}
	}
	if len(fields) != 0 {
		return ptzFixtureCommand{}, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return cmd, nil
}

// StrictModel forbids extra keys but Pydantic's float fields still coerce
// decimal strings and booleans. Reject Go-only hexadecimal float syntax.
var ptzDecimal = regexp.MustCompile(`^[+-]?(?:[0-9](?:_?[0-9])*(?:\.(?:[0-9](?:_?[0-9])*)?)?|\.[0-9](?:_?[0-9])*)(?:[eE][+-]?[0-9](?:_?[0-9])*)?$`)

func ptzFixtureNumber(value any) (float64, bool) {
	var raw string
	switch v := value.(type) {
	case json.Number:
		raw = string(v)
	case string:
		raw = strings.TrimSpace(v)
		if !ptzDecimal.MatchString(raw) {
			return 0, false
		}
		raw = strings.ReplaceAll(raw, "_", "")
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
	n, err := strconv.ParseFloat(raw, 64)
	return n, err == nil && ptzFinite(n)
}

func ptzFinite(n float64) bool { return !math.IsNaN(n) && !math.IsInf(n, 0) }

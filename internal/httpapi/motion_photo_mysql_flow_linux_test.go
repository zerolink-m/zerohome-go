package httpapi

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Run with a local Docker daemon and both pinned images already present:
// ZEROHOME_TEST_MOTION_PHOTO_MYSQL=1 go test -count=1 -run '^TestMotionPhotoMySQLFlow$' -v ./internal/httpapi
func TestMotionPhotoMySQLFlow(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_MOTION_PHOTO_MYSQL") != "1" {
		t.Skip("set ZEROHOME_TEST_MOTION_PHOTO_MYSQL=1 to run the disposable MySQL motion photo flow")
	}
	db := startMotionPhotoFlowMySQL(t)
	repo := store.Store{DB: db}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	now := time.Now().Truncate(time.Second)
	const ua = "MotionPhotoMySQLFlow/1.0"
	register := func(email string) (int64, string) {
		t.Helper()
		id, token, err := repo.Register(ctx, "Motion", "Fixture", email, "fixture-only-password", ua, "127.0.0.1", now)
		if err != nil {
			t.Fatalf("register fixture user: %v", err)
		}
		return id, token
	}
	ownerID, ownerToken := register("owner@example.test")
	_, strangerToken := register("stranger@example.test")
	if _, err := db.ExecContext(ctx, `UPDATE users SET motion_detection_allowed = 1 WHERE id = ?`, ownerID); err != nil {
		t.Fatal(err)
	}
	result, err := db.ExecContext(ctx, `INSERT INTO cams
		(owner, name, enabled, protocol, address, port, username, password, added_at, updated_at)
		VALUES (?, 'Synthetic camera', 1, 'rtsp', 'camera.example.test', 554, '', '', ?, ?)`, ownerID, now.Unix(), now.Unix())
	if err != nil {
		t.Fatal(err)
	}
	cameraID, err := result.LastInsertId()
	if err != nil || cameraID <= 0 {
		t.Fatalf("create camera: id=%d err=%v", cameraID, err)
	}
	settings, _, err := repo.GetOrPatchPushSettings(ctx, store.Principal{UserID: ownerID, Role: "user"}, "cams", cameraID,
		store.PushSettingsPatch{"enabled": 1, "motion_detection_enabled": 1, "motion_detect_person": 1,
			"motion_min_confidence": .5, "motion_min_object_size": .125}, now)
	if err != nil || settings.MotionDetectionEnabled != 1 {
		t.Fatalf("enable fixture motion preferences: %+v (%v)", settings, err)
	}

	root := t.TempDir()
	local, err := motionstore.Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := local.Close(); err != nil {
			t.Errorf("close photo store: %v", err)
		}
	})
	api, err := newServerWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{})
	if err != nil {
		t.Fatal(err)
	}
	// The HTTP server has no public photo-store wiring yet. Use its real route
	// with the same storage root and SQL repository as the motion session.
	api.motionPhotoStore = local
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)

	get := func(t *testing.T, eventID int64, token string, status int) (http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/v1/motion_events/%d/photo", server.URL, eventID), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("User-Agent", ua)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status || res.Header.Get("Cache-Control") != "private, no-store" {
			t.Fatalf("GET photo: status=%d (want %d), cache=%q, read error=%v", res.StatusCode, status, res.Header.Get("Cache-Control"), err)
		}
		return res.Header, body
	}

	var readyFilename string
	for _, tc := range []struct {
		name           string
		cancelAfterPut bool
		wantState      store.MotionPhotoState
	}{
		{"ready", false, store.MotionPhotoReady},
		{"canceled-after-put", true, store.MotionPhotoFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flowCtx, stop := context.WithCancel(ctx)
			defer stop()
			frames := &motionPhotoFlowFrames{stop: stop, frames: [2]motion.Frame{
				motionPhotoFlowJPEGFrame(t, now.Add(-time.Second), 13),
				motionPhotoFlowJPEGFrame(t, now, 64),
			}}
			detector := &motionPhotoFlowDetector{}
			photos := &motionPhotoFlowPhotos{Local: local, beforePut: func(key string) {
				var state string
				if err := db.QueryRowContext(ctx, "SELECT photo_state FROM motion_events WHERE photo_key = ?", key).Scan(&state); err != nil || state != "uploading" {
					t.Fatalf("event not committed as uploading before Put: state=%q err=%v", state, err)
				}
			}}
			if tc.cancelAfterPut {
				photos.afterPut = stop
			}
			var write store.MotionWriteResult
			var state store.MotionPhotoState
			var saveErr error
			var writes int
			err := motion.Run(flowCtx, cameraID, motion.Config{
				Detector: detector,
				OpenFrames: func(context.Context, int64) (motion.FrameSource, error) {
					return frames, nil
				},
				LoadPreferences: func(context.Context, int64) ([]motion.Preference, error) {
					return []motion.Preference{{Person: settings.MotionDetectPerson == 1,
						MinConfidence: settings.MotionMinConfidence, MinObjectSize: settings.MotionMinObjectSize}}, nil
				},
				Store: motionPhotoFlowWriter(func(ctx context.Context, id int64, detection store.MotionDetection) (store.MotionWriteResult, error) {
					writes++
					write, state, saveErr = motion.SavePhoto(ctx, repo, photos, id, detection, detector.latestJPEG)
					return write, saveErr
				}),
				OnFrameError: func(err error) { t.Errorf("motion frame error: %v", err) },
			})
			var wantSaveErr error
			if tc.cancelAfterPut {
				wantSaveErr = context.Canceled
			}
			if !errors.Is(err, context.Canceled) || !frames.closed || detector.calls != 2 || writes != 1 || photos.written != 1 ||
				!errors.Is(saveErr, wantSaveErr) || state != tc.wantState || write.EventID <= 0 || write.JobID <= 0 {
				t.Fatalf("motion flow: run=%v closed=%v detections=%d writes=%d puts=%d save=(%+v, %q, %v)",
					err, frames.closed, detector.calls, writes, photos.written, write, state, saveErr)
			}
			filename := assertMotionPhotoFlowRows(t, ctx, db, write, cameraID, ownerID, now.Unix(), tc.wantState)
			if tc.cancelAfterPut {
				exists, err := local.Exists(write.PhotoKey)
				if err != nil || exists {
					t.Fatalf("failed upload left an object: exists=%v err=%v", exists, err)
				}
				h, body := get(t, write.EventID, ownerToken, http.StatusNotFound)
				assertMotionPhotoFlowError(t, h, body, "215", root, filename, write.PhotoKey)
				return
			}

			readyFilename = filename
			h, body := get(t, write.EventID, ownerToken, http.StatusOK)
			if h.Get("Content-Type") != "image/jpeg" || h.Get("X-Content-Type-Options") != "nosniff" ||
				h.Get("Content-Disposition") != fmt.Sprintf(`attachment; filename="%s"`, filename) || !bytes.Equal(body, frames.frames[1].Pixels) {
				t.Fatalf("photo response did not return the latest frame as a JPEG attachment: %v", h)
			}
			decoded, err := jpeg.Decode(bytes.NewReader(body))
			if err != nil {
				t.Fatalf("decode served JPEG: %v", err)
			}
			if got := decoded.Bounds(); got != image.Rect(0, 0, 192, 192) {
				t.Fatalf("unexpected served image bounds: %v", got)
			}
			h, body = get(t, write.EventID, "", http.StatusUnauthorized)
			assertMotionPhotoFlowError(t, h, body, "177", root, filename, write.PhotoKey)
			h, body = get(t, write.EventID, strangerToken, http.StatusForbidden)
			assertMotionPhotoFlowError(t, h, body, "189", root, filename, write.PhotoKey)
		})
	}
	if t.Failed() {
		return
	}
	entries, err := os.ReadDir(filepath.Join(root, "motion", fmt.Sprint(cameraID)))
	if err != nil || len(entries) != 1 || entries[0].Name() != readyFilename {
		t.Fatalf("photo directory is not clean (want only ready photo %q): %v (%v)", readyFilename, entries, err)
	}
	var events, jobs int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM motion_events),
		(SELECT COUNT(*) FROM notification_jobs)`).Scan(&events, &jobs); err != nil || events != 2 || jobs != 2 {
		t.Fatalf("want exactly two event/job pairs, got events=%d jobs=%d err=%v", events, jobs, err)
	}
}

func assertMotionPhotoFlowRows(t *testing.T, ctx context.Context, db *sql.DB, write store.MotionWriteResult, cameraID, ownerID, at int64, wantState store.MotionPhotoState) string {
	t.Helper()
	var cam, detectedAt int64
	var kind, filename, key, state string
	var confidence, size float64
	var box motion.Box
	var recipients []byte
	err := db.QueryRowContext(ctx, `SELECT cam_id, detected_at, object_type, confidence, object_size,
		photo_filename, photo_key, photo_state, bbox_x, bbox_y, bbox_width, bbox_height, notified_user_ids
		FROM motion_events WHERE id = ?`, write.EventID).Scan(&cam, &detectedAt, &kind, &confidence, &size,
		&filename, &key, &state, &box.X, &box.Y, &box.Width, &box.Height, &recipients)
	if err != nil {
		t.Fatalf("read committed event: %v", err)
	}
	var userIDs []int64
	if cam != cameraID || detectedAt != at || kind != "person" || confidence != .875 || size != .25 ||
		box != (motion.Box{X: 64, Y: 16, Width: 96, Height: 96}) || state != string(wantState) ||
		filename != path.Base(write.PhotoKey) || key != write.PhotoKey ||
		json.Unmarshal(recipients, &userIDs) != nil || !slices.Equal(userIDs, []int64{ownerID}) {
		t.Fatalf("unexpected event: cam=%d at=%d type=%q confidence=%g size=%g bbox=%+v filename=%q key=%q state=%q recipients=%s",
			cam, detectedAt, kind, confidence, size, box, filename, key, state, recipients)
	}
	var deviceType, jobKey, jobState string
	var attempts int
	var payload []byte
	err = db.QueryRowContext(ctx, `SELECT kind, device_type, device_id, photo_key, state, attempts, available_at, payload
		FROM notification_jobs WHERE id = ?`, write.JobID).Scan(&kind, &deviceType, &cam, &jobKey, &jobState, &attempts, &detectedAt, &payload)
	var job struct {
		ObjectType string  `json:"object_type"`
		UserIDs    []int64 `json:"user_ids"`
	}
	if err != nil || kind != "motion" || deviceType != "cams" || cam != cameraID || jobKey != key ||
		jobState != "pending" || attempts != 0 || detectedAt != at || json.Unmarshal(payload, &job) != nil ||
		job.ObjectType != "person" || !slices.Equal(job.UserIDs, []int64{ownerID}) {
		t.Fatalf("unexpected notification job: kind=%q device=%s/%d key=%q state=%q attempts=%d available=%d payload=%s err=%v",
			kind, deviceType, cam, jobKey, jobState, attempts, detectedAt, payload, err)
	}
	return filename
}

func assertMotionPhotoFlowError(t *testing.T, h http.Header, body []byte, code string, private ...string) {
	t.Helper()
	var envelope struct{ Code string }
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Code != code || h.Get("Content-Disposition") != "" {
		t.Fatalf("expected photo error code %s without an attachment: got code %q, decode=%v", code, envelope.Code, err)
	}
	for _, value := range private {
		if strings.Contains(string(body), value) {
			t.Fatal("photo error response leaked storage details")
		}
	}
}

func motionPhotoFlowJPEGFrame(t *testing.T, at time.Time, x int) motion.Frame {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 192, 192))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{R: 32, G: 48, B: 64, A: 255}), image.Point{}, draw.Src)
	draw.Draw(img, image.Rect(x, 16, x+96, 112), image.NewUniform(color.RGBA{R: 230, G: 170, B: 60, A: 255}), image.Point{}, draw.Src)
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatal(err)
	}
	return motion.Frame{CapturedAt: at, Width: 192, Height: 192, Pixels: encoded.Bytes()}
}

type motionPhotoFlowFrames struct {
	frames [2]motion.Frame
	stop   context.CancelFunc
	next   int
	closed bool
}

func (s *motionPhotoFlowFrames) Next(ctx context.Context) (motion.Frame, error) {
	if s.next == len(s.frames) {
		s.stop()
		return motion.Frame{}, ctx.Err()
	}
	frame := s.frames[s.next]
	s.next++
	return frame, nil
}

func (s *motionPhotoFlowFrames) Close() { s.closed = true }

type motionPhotoFlowDetector struct {
	latestJPEG []byte
	calls      int
}

func (d *motionPhotoFlowDetector) Detect(_ context.Context, frame motion.Frame) ([]motion.Detection, error) {
	// The two boxes overlap enough to form one track, but move more than 50 px.
	x, confidence := int64(13), .75
	if d.calls == 1 {
		x, confidence = 64, 1
	}
	d.calls++
	d.latestJPEG = frame.Pixels
	return []motion.Detection{{ObjectType: "person", Confidence: confidence,
		Box: motion.Box{X: x, Y: 16, Width: 96, Height: 96}}}, nil
}

type motionPhotoFlowWriter func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error)

func (f motionPhotoFlowWriter) PersistMotionDetection(ctx context.Context, id int64, d store.MotionDetection) (store.MotionWriteResult, error) {
	return f(ctx, id, d)
}

type motionPhotoFlowPhotos struct {
	*motionstore.Local
	beforePut func(string)
	afterPut  func()
	written   int
}

func (p *motionPhotoFlowPhotos) Put(key string, data []byte) error {
	p.beforePut(key)
	if err := p.Local.Put(key, data); err != nil {
		return err
	}
	p.written++
	if p.afterPut != nil {
		p.afterPut()
	}
	return nil
}

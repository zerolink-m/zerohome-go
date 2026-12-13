package httpapi

import (
	"bytes"
	"context"
	"errors"
	"image/jpeg"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// CameraSnapshotExtractor is a trusted adapter to an isolated, resource-limited
// decoder, with no network or filesystem inputs. Decode one JPEG from fMP4,
// honor cancellation, reap before returning and never retain the reader/writer.
type CameraSnapshotExtractor func(context.Context, io.Reader, io.Writer) error

type cameraSnapshotRepository interface {
	ShareAccessRepository
	CheckCameraSnapshot(context.Context, store.Principal, int64, int64) error
}

type cameraSnapshotService struct {
	repo    cameraSnapshotRepository
	extract CameraSnapshotExtractor
}

const (
	cameraSnapshotTimeout = 5 * time.Second
	cameraSnapshotMaxJPEG = 2 << 20
)

// Bound decoder work across handlers, including retiring camera generations.
var cameraSnapshotSlots = make(chan struct{}, 2)

// NewWithAccountsAndCameraSnapshots opts a supervised CameraMedia handler into
// snapshots. Ordinary servers and media fixtures never activate a decoder.
func NewWithAccountsAndCameraSnapshots(version string, repo SessionRepository, config AuthConfig, media MediaConfig, runtime *CameraMedia, extract CameraSnapshotExtractor) (http.Handler, error) {
	access, ok := repo.(cameraSnapshotRepository)
	if !ok || extract == nil || runtime == nil || runtime.stream == nil || !runtime.stream.follow || runtime.stream.hub == nil || runtime.stream.ctx == nil {
		return nil, errors.New("camera snapshots require active media, access checks and an isolated extractor")
	}
	h, err := NewWithAccountsAndCameraMedia(version, repo, config, media, runtime)
	if err != nil {
		return nil, err
	}
	h.(*server).cameraSnapshot = &cameraSnapshotService{repo: access, extract: extract}
	return h, nil
}

func (s *server) serveCameraSnapshot(w http.ResponseWriter, r *http.Request) bool {
	if s.cameraSnapshot == nil || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	rawID, match := strings.CutSuffix(path, "/snapshot")
	if !ok || !match || rawID == "" || strings.Contains(rawID, "/") {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	ctx, cancel := context.WithTimeout(r.Context(), cameraSnapshotTimeout)
	defer cancel()
	if err := s.writeCameraSnapshot(w, r.WithContext(ctx), rawID); err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
	}
	return true
}

func (s *server) writeCameraSnapshot(w http.ResponseWriter, r *http.Request, rawID string) error {
	if r.ContentLength != 0 {
		return s.sessionError("066", "Snapshot does not take a request body", nil)
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != rawID {
		return s.sessionError("269", "Invalid camera ID", nil)
	}
	stream := s.fixtureCameraStream
	raw, query := recordingCredential(r)
	// Recheck the same identity and current camera grant after decoding, before
	// releasing any private bytes. Never promote a share to an owner session.
	authorize := func() (store.Principal, int64, error) {
		p, share, err := s.authorizeHLSSegmentViewer(r, id, raw, query)
		if err != nil {
			return p, share, err
		}
		if share == 0 && p.SessionID <= 0 {
			return p, share, s.sessionError("167", "Invalid session", nil)
		}
		if id != stream.id {
			return p, share, s.sessionError("215", "Camera not found", nil)
		}
		err = s.cameraSnapshot.repo.CheckCameraSnapshot(r.Context(), p, share, id)
		switch {
		case errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrForbidden):
			err = s.sessionError("215", "Camera not found", nil)
		case err != nil:
			err = s.sessionError("373", "Camera unavailable", nil)
		}
		return p, share, err
	}
	p, share, err := authorize()
	if err != nil {
		return err
	}
	select {
	case cameraSnapshotSlots <- struct{}{}:
	default:
		return s.sessionError("373", "Camera snapshot service is busy", nil)
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(stream.ctx, cancel)()
	gen := stream.hub.Generation()
	failed := s.sessionError("332", "Camera snapshot unavailable", nil)
	// Unbuffered handoff transfers slot ownership to the writer. On timeout
	// the worker keeps its slot until even a delinquent adapter has returned.
	result := make(chan []byte)
	go func() {
		data := s.cameraSnapshot.frame(ctx, stream, gen)
		select {
		case result <- data:
		case <-ctx.Done():
			<-cameraSnapshotSlots
		}
	}()
	var data []byte
	select {
	case <-ctx.Done():
		return failed
	case <-gen.Ended:
		return failed
	case data = <-result:
		defer func() { <-cameraSnapshotSlots }()
	}
	if data == nil || ctx.Err() != nil {
		return failed
	}
	current, currentShare, err := authorize()
	if err != nil {
		return err
	}
	if current != p || currentShare != share {
		return s.sessionError("167", "Invalid credential", nil)
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(cameraStreamWriteTimeout))
	if ctx.Err() != nil || stream.ctx.Err() != nil || stream.hub.Generation().ID != gen.ID {
		return failed
	}
	w.Header().Set("Content-Type", "image/jpeg")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
	return nil
}

func (svc *cameraSnapshotService) frame(ctx context.Context, stream *fixtureCameraStream, gen ingest.Generation) []byte {
	if stream.ctx.Err() != nil || ctx.Err() != nil {
		return nil
	}
	sub, ok := stream.hub.SubscribeGeneration(gen.ID)
	if !ok {
		return nil
	}
	defer sub.Close()
	init, err := sub.Next(ctx)
	if err != nil || len(init) == 0 || len(init) > fmp4.MaxInitBytes {
		return nil
	}
	// Standalone boxes and a truncated replay GOP may precede a keyframe.
	remaining := fmp4.MaxFragmentBytes
	for range 32 {
		fragment, err := sub.Next(ctx)
		if err != nil || len(fragment) > remaining {
			return nil
		}
		remaining -= len(fragment)
		if !isCameraMediaFragment(fragment) || fmp4.StartsWithNonSync(fragment) {
			continue
		}
		sub.Close()
		if ctx.Err() != nil || stream.ctx.Err() != nil || stream.hub.Generation().ID != gen.ID {
			return nil
		}
		var out snapshotJPEG
		input := io.MultiReader(bytes.NewReader(init), bytes.NewReader(fragment))
		if svc.extract(ctx, input, &out) != nil || out.overflow || ctx.Err() != nil || !bytes.HasSuffix(out.data, []byte{0xff, 0xd9}) {
			return nil
		}
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(out.data))
		if err != nil || cfg.Width < 1 || cfg.Height < 1 || int64(cfg.Width)*int64(cfg.Height) > 16<<20 {
			return nil
		}
		return out.data
	}
	return nil
}

type snapshotJPEG struct {
	data     []byte
	overflow bool
}

func (w *snapshotJPEG) Write(b []byte) (int, error) {
	if w.overflow || len(b) > cameraSnapshotMaxJPEG-len(w.data) {
		w.overflow = true
		return 0, io.ErrShortWrite
	}
	w.data = append(w.data, b...)
	return len(b), nil
}

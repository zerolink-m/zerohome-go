package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type clusterReadRepository interface {
	ReadClusterStatus(context.Context, store.Principal, string, int64) (store.ClusterStatus, error)
	ListAssignments(context.Context, store.Principal, store.RuntimeQuery) ([]store.Assignment, int, error)
	GetAssignment(context.Context, store.Principal, string, int64) (store.Assignment, error)
}

const clusterIdentityPath = "/data/zerocams/node-id"

func (s *server) serveClusterRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(clusterReadRepository)
	if !ok || r.Method == http.MethodOptions {
		return false
	}
	const assignments = "/v1/assignments"
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	cluster := path == "/v1/cluster"
	var fn, id string
	if !cluster && path != assignments {
		tail, found := strings.CutPrefix(path, assignments+"/")
		if !found {
			return false
		}
		fn, id, found = strings.Cut(tail, "/")
		if !found || fn == "" || id == "" || strings.ContainsRune(id, '/') {
			return false
		}
	}
	if trailingSlash {
		target := *r.URL
		target.Path, target.RawPath = path, strings.TrimSuffix(target.RawPath, "/")
		target.Scheme, target.Host = "http", r.Host
		if r.TLS != nil {
			target.Scheme = "https"
		}
		w.Header().Set("Location", target.String())
		w.Header().Set("Content-Length", "0")
		w.Header().Set("Cursed-Code", "055")
		w.WriteHeader(http.StatusTemporaryRedirect)
		return true
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readCluster(r, repo, cluster, fn, id)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readCluster(r *http.Request, repo clusterReadRepository, cluster bool, fn, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	limit, capacity := &s.assignmentReadLimit, 60.
	if cluster {
		limit, capacity = &s.clusterReadLimit, 20.
	}
	refill := capacity / 60
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	var q runtimeQuery
	if !cluster && fn == "" {
		params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
		query, err := parseRuntimeQuery(params, []string{"function", "resource_id", "expires_at", "updated_at"}, []string{"function", "owner_node_id"})
		if err != nil {
			return result, s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
		}
		q = query
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	forbidden := s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	if p.UserID <= 0 || p.Role != "admin" {
		return result, forbidden
	}
	result.Code = "SUCCESS"
	var operation string
	switch {
	case cluster:
		operation = "read cluster status"
		var status store.ClusterStatus
		var nodeID string
		nodeID, err = clusterLocalNodeID(clusterIdentityPath)
		if err == nil {
			status, err = repo.ReadClusterStatus(ctx, p, nodeID, now.Unix())
		}
		result.Data = cursedapi.Record{"cluster": status}
	case fn == "":
		operation = "list assignments"
		var rows []store.Assignment
		var total int
		rows, total, err = repo.ListAssignments(ctx, p, q.RuntimeQuery)
		if len(rows) == 0 {
			rows = []store.Assignment{}
			result.Code = "EMPTY_RESULT"
		}
		result.Data = cursedapi.Record{"assignments": rows, "settings": q.Settings(total)}
	default:
		operation = "read assignment"
		paths := cursedapi.Record{}
		id := parseItemPathInt(paths, "resource_id", rawID)
		if len(paths) != 0 {
			return cursedapi.Result{}, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
		}
		var row store.Assignment
		row, err = repo.GetAssignment(ctx, p, fn, id)
		result.Data = cursedapi.Record{"assignment": row}
	}
	switch {
	case errors.Is(err, store.ErrForbidden):
		return cursedapi.Result{}, forbidden
	case errors.Is(err, store.ErrAssignmentNotFound):
		return cursedapi.Result{}, s.sessionError("215", "Assignment not found", nil)
	case err != nil:
		return cursedapi.Result{}, s.sessionFailure(operation)
	default:
		return result, nil
	}
}

// Read the identity of an existing Python installation without registering a
// node or creating any files. On a fresh install report an explicit bootstrap
// ID or the hostname rather than inventing a persistent identity on GET.
func clusterLocalNodeID(path string) (string, error) {
	const limit = 4096
	// Non-blocking open prevents an unexpected FIFO from stalling a request.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		if requested := strings.TrimSpace(os.Getenv("BOOTSTRAP_NODE_ID")); requested != "" {
			if len([]rune(requested)) > 64 {
				return "", errors.New("bootstrap node ID exceeds 64 characters")
			}
			return requested, nil
		}
		host, _ := os.Hostname()
		if host == "" {
			host = "node"
		}
		runes := []rune(host)
		return string(runes[:min(64, len(runes))]), nil
	}
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return "", errors.New("invalid local node identity file")
	}
	body, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return "", err
	}
	if len(body) > limit {
		return "", errors.New("invalid local node identity file")
	}
	id := strings.TrimSpace(string(body))
	if strings.HasPrefix(id, "{") {
		var record struct {
			NodeID string `json:"node_id"`
		}
		if err := json.Unmarshal(body, &record); err != nil {
			return "", errors.New("invalid local node identity record")
		}
		id = strings.TrimSpace(record.NodeID)
	}
	if id == "" {
		return "", errors.New("empty local node identity file")
	}
	runes := []rune(id)
	return string(runes[:min(64, len(runes))]), nil
}

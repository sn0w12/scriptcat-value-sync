package server

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"scriptcat-value-sync/internal/config"
	"scriptcat-value-sync/internal/store"
	"scriptcat-value-sync/internal/userscript"
)

const (
	defaultGroup         = "default"
	reservedPrefix       = "__vsync__"
	maxKeyBytes          = 512
	maxValueBytes        = 4 << 20
	maxChangesPerRequest = 500
	maxRequestBytes      = 32 << 20
	defaultPullLimit     = 500
	maxPullLimit         = 1000
	maxLongPollWait      = 300000
)

var groupRegexp = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

var streamHeartbeatInterval = 20 * time.Second

const streamWriteTimeout = 30 * time.Second

type server struct {
	store   *store.Store
	cfg     config.Config
	waitMu  sync.Mutex
	waiters map[string]map[chan struct{}]struct{}
}

func NewHandler(data *store.Store, cfg config.Config) http.Handler {
	if cfg.PollIntervalMS <= 0 {
		cfg.PollIntervalMS = 5000
	}
	if cfg.LocalWatchIntervalMS <= 0 {
		cfg.LocalWatchIntervalMS = 500
	}
	s := &server{store: data, cfg: cfg, waiters: make(map[string]map[chan struct{}]struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		s.serveLanding(w, r, defaultGroup)
	})
	mux.HandleFunc("GET /g/{group}", s.handleGroupLanding)
	mux.HandleFunc("GET /g/{group}/{$}", s.handleGroupLanding)
	mux.HandleFunc("GET /g/{group}/sync.user.js", s.handleEnginePath)
	mux.HandleFunc("GET /sync.user.js", s.handleEngineQuery)
	mux.Handle("GET /api/v1/groups", s.requireToken(http.HandlerFunc(s.handleListGroups)))
	mux.Handle("GET /api/v1/groups/{group}/changes", s.requireToken(http.HandlerFunc(s.handlePull)))
	mux.Handle("POST /api/v1/groups/{group}/changes", s.requireToken(http.HandlerFunc(s.handlePush)))
	mux.Handle("GET /api/v1/groups/{group}/stream", s.requireToken(http.HandlerFunc(s.handleStream)))
	return securityHeaders(mux)
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *server) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, supplied, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		supplied = strings.TrimSpace(supplied)
		authorized := ok && strings.EqualFold(scheme, "Bearer") &&
			subtle.ConstantTimeCompare([]byte(supplied), []byte(s.cfg.Token)) == 1
		if !authorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="value-sync"`)
			writeAPIError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func validGroup(group string) bool {
	return groupRegexp.MatchString(group)
}

func storageNameFor(group string) string {
	return "vsync-" + group
}

func (s *server) baseURL(r *http.Request) string {
	if s.cfg.PublicURL != "" {
		return s.cfg.PublicURL
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if proto := firstForwardedValue(r.Header.Get("X-Forwarded-Proto")); proto == "http" || proto == "https" {
		scheme = proto
	}
	host := r.Host
	if forwarded := firstForwardedValue(r.Header.Get("X-Forwarded-Host")); validURLHost(forwarded) {
		host = forwarded
	}
	if !validURLHost(host) {
		host = "localhost"
	}
	return scheme + "://" + host
}

func firstForwardedValue(value string) string {
	if value == "" {
		return ""
	}
	first, _, _ := strings.Cut(value, ",")
	return strings.TrimSpace(first)
}

func validURLHost(host string) bool {
	if host == "" {
		return false
	}
	for _, r := range host {
		if r <= 0x20 || r == 0x7f || r == '/' || r == '\\' || r == '@' || r == '?' || r == '#' {
			return false
		}
	}
	parsed, err := url.Parse("http://" + host)
	return err == nil && parsed.Host == host && parsed.Hostname() != ""
}

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type landingData struct {
	Group       string
	StorageName string
	InstallPath string
}

var landingTemplate = template.Must(template.New("landing").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ScriptCat Value Sync</title>
</head>
<body>
<h1>ScriptCat Value Sync</h1>
<p>Group: <code>{{.Group}}</code></p>
<p>1. Install the sync engine in ScriptCat: <a href="{{.InstallPath}}">{{.InstallPath}}</a></p>
<p>2. In ScriptCat, open this script's menu and run "Value Sync: set API token". The server URL is prefilled from the install URL.</p>
<p>3. Add <code>@storageName {{.StorageName}}</code> to the metadata of every script whose values should sync in this group.</p>
<p>Other groups use <code>/g/&lt;group&gt;/</code>. The HTTP API lives under <code>/api/v1/</code> and requires the shared bearer token.</p>
</body>
</html>
`))

func (s *server) serveLanding(w http.ResponseWriter, r *http.Request, group string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
	w.Header().Set("Cache-Control", "no-store")
	data := landingData{
		Group:       group,
		StorageName: storageNameFor(group),
		InstallPath: "/g/" + url.PathEscape(group) + "/sync.user.js",
	}
	if err := landingTemplate.Execute(w, data); err != nil {
		slog.Error("render landing page", "error", err)
	}
}

func (s *server) handleGroupLanding(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	if !validGroup(group) {
		http.Error(w, "invalid group: use 1 to 64 characters from A-Z, a-z, 0-9, underscore, and hyphen, starting with a letter or digit", http.StatusBadRequest)
		return
	}
	s.serveLanding(w, r, group)
}

func (s *server) handleEnginePath(w http.ResponseWriter, r *http.Request) {
	s.serveEngine(w, r, r.PathValue("group"))
}

func (s *server) handleEngineQuery(w http.ResponseWriter, r *http.Request) {
	group := r.URL.Query().Get("group")
	if group == "" {
		group = defaultGroup
	}
	s.serveEngine(w, r, group)
}

func (s *server) serveEngine(w http.ResponseWriter, r *http.Request, group string) {
	if !validGroup(group) {
		http.Error(w, "invalid group: use 1 to 64 characters from A-Z, a-z, 0-9, underscore, and hyphen, starting with a letter or digit", http.StatusBadRequest)
		return
	}
	body, err := userscript.Render(group, storageNameFor(group), s.baseURL(r), s.cfg.PollIntervalMS, s.cfg.LocalWatchIntervalMS)
	if err != nil {
		slog.Error("render sync engine", "error", err)
		http.Error(w, "failed to render userscript", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if _, err := io.WriteString(w, body); err != nil {
		slog.Warn("write userscript", "error", err)
	}
}

type groupListResponse struct {
	Groups []groupJSON `json:"groups"`
}

type groupJSON struct {
	Group      string `json:"group"`
	Rev        int64  `json:"rev"`
	Keys       int    `json:"keys"`
	Tombstones int    `json:"tombstones"`
	CreatedAt  int64  `json:"createdAt"`
	UpdatedAt  int64  `json:"updatedAt"`
}

func (s *server) handleListGroups(w http.ResponseWriter, r *http.Request) {
	groups, err := s.store.ListGroups(r.Context())
	if err != nil {
		slog.Error("list groups", "error", err)
		writeAPIError(w, http.StatusInternalServerError, "failed to list groups")
		return
	}
	resp := groupListResponse{Groups: make([]groupJSON, 0, len(groups))}
	for _, info := range groups {
		resp.Groups = append(resp.Groups, groupJSON{
			Group:      info.Group,
			Rev:        info.Rev,
			Keys:       info.Keys,
			Tombstones: info.Tombstones,
			CreatedAt:  info.CreatedAt,
			UpdatedAt:  info.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

type pullResponse struct {
	Group   string       `json:"group"`
	Server  string       `json:"server"`
	Cursor  int64        `json:"cursor"`
	Latest  int64        `json:"latest"`
	HasMore bool         `json:"hasMore"`
	Changes []pullChange `json:"changes"`
}

type pullChange struct {
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value,omitempty"`
	Deleted   bool            `json:"deleted"`
	Rev       int64           `json:"rev"`
	UpdatedAt int64           `json:"updatedAt"`
}

func (s *server) handlePull(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	if !validGroup(group) {
		writeAPIError(w, http.StatusBadRequest, "invalid group name")
		return
	}
	since, err := parseQueryInt(r.URL.Query().Get("since"), 0, 0, math.MaxInt64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "since must be a non-negative integer")
		return
	}
	limit, err := parseQueryInt(r.URL.Query().Get("limit"), defaultPullLimit, 1, maxPullLimit)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "limit must be an integer between 1 and 1000")
		return
	}
	wait, err := parseQueryInt(r.URL.Query().Get("wait"), 0, 0, math.MaxInt64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "wait must be a non-negative integer")
		return
	}
	if wait > maxLongPollWait {
		wait = maxLongPollWait
	}
	if provided := r.URL.Query().Get("server"); provided != "" && provided != s.store.ServerID() {
		writeJSON(w, http.StatusConflict, apiErrorBody{
			Error:  "server identity changed; reset the client cursor",
			Code:   "server_reset",
			Server: s.store.ServerID(),
		})
		return
	}
	var wake <-chan struct{}
	unsubscribe := func() {}
	if wait > 0 {
		wake, unsubscribe = s.subscribe(group)
		defer unsubscribe()
	}
	var timer *time.Timer
	var timedOut <-chan time.Time
	if wait > 0 {
		timer = time.NewTimer(time.Duration(wait) * time.Millisecond)
		defer timer.Stop()
		timedOut = timer.C
	}
	var result store.PullResult
	for {
		result, err = s.store.Pull(r.Context(), group, since, int(limit))
		if err != nil {
			slog.Error("pull changes", "group", group, "error", err)
			writeAPIError(w, http.StatusInternalServerError, "failed to load changes")
			return
		}
		if since > result.Latest {
			latest := result.Latest
			writeJSON(w, http.StatusConflict, apiErrorBody{
				Error:  "cursor is ahead of server state; reset the client cursor",
				Code:   "cursor_ahead",
				Latest: &latest,
			})
			return
		}
		if len(result.Changes) > 0 || timedOut == nil {
			break
		}
		select {
		case <-wake:
		case <-timedOut:
			timedOut = nil
		case <-r.Context().Done():
			return
		}
	}
	cursor := since
	if len(result.Changes) > 0 {
		cursor = result.Changes[len(result.Changes)-1].Rev
	}
	etag := fmt.Sprintf(`"%s-%d"`, group, cursor)
	w.Header().Set("ETag", etag)
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNotModified)
		return
	}
	resp := pullResponse{
		Group:   group,
		Server:  s.store.ServerID(),
		Cursor:  cursor,
		Latest:  result.Latest,
		HasMore: result.HasMore,
		Changes: make([]pullChange, 0, len(result.Changes)),
	}
	for _, change := range result.Changes {
		item := pullChange{
			Key:       change.Key,
			Deleted:   change.Deleted,
			Rev:       change.Rev,
			UpdatedAt: change.UpdatedAt,
		}
		if !change.Deleted {
			item.Value = json.RawMessage(change.Value)
		}
		resp.Changes = append(resp.Changes, item)
	}
	writeJSON(w, http.StatusOK, resp)
}

func writeStreamEvent(rc *http.ResponseController, w http.ResponseWriter, event string, data []byte) error {
	if err := rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
		return err
	}
	return rc.Flush()
}

func writeStreamComment(rc *http.ResponseController, w http.ResponseWriter, comment string) error {
	if err := rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := fmt.Fprintf(w, ": %s\n\n", comment); err != nil {
		return err
	}
	return rc.Flush()
}

func (s *server) startStream(w http.ResponseWriter) (*http.ResponseController, error) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return nil, err
	}
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return nil, err
	}
	if err := writeStreamComment(rc, w, "connected"); err != nil {
		return nil, err
	}
	return rc, nil
}

func (s *server) writeStreamReset(w http.ResponseWriter, rc *http.ResponseController, body apiErrorBody) {
	payload, err := json.Marshal(body)
	if err != nil {
		return
	}
	_ = writeStreamEvent(rc, w, "reset", payload)
}

func (s *server) handleStream(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	if !validGroup(group) {
		writeAPIError(w, http.StatusBadRequest, "invalid group name")
		return
	}
	since, err := parseQueryInt(r.URL.Query().Get("since"), 0, 0, math.MaxInt64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "since must be a non-negative integer")
		return
	}
	limit, err := parseQueryInt(r.URL.Query().Get("limit"), defaultPullLimit, 1, maxPullLimit)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "limit must be an integer between 1 and 1000")
		return
	}
	rc, err := s.startStream(w)
	if err != nil {
		slog.Warn("start change stream", "group", group, "error", err)
		return
	}
	if provided := r.URL.Query().Get("server"); provided != "" && provided != s.store.ServerID() {
		s.writeStreamReset(w, rc, apiErrorBody{
			Error:  "server identity changed; reset the client cursor",
			Code:   "server_reset",
			Server: s.store.ServerID(),
		})
		return
	}
	wake, unsubscribe := s.subscribe(group)
	defer unsubscribe()
	heartbeat := time.NewTicker(streamHeartbeatInterval)
	defer heartbeat.Stop()
	cursor := since
	for {
		result, err := s.store.Pull(r.Context(), group, cursor, int(limit))
		if err != nil {
			slog.Error("stream pull changes", "group", group, "error", err)
			return
		}
		if cursor > result.Latest {
			latest := result.Latest
			s.writeStreamReset(w, rc, apiErrorBody{
				Error:  "cursor is ahead of server state; reset the client cursor",
				Code:   "cursor_ahead",
				Latest: &latest,
			})
			return
		}
		if len(result.Changes) > 0 {
			next := result.Changes[len(result.Changes)-1].Rev
			resp := pullResponse{
				Group:   group,
				Server:  s.store.ServerID(),
				Cursor:  next,
				Latest:  result.Latest,
				HasMore: result.HasMore,
				Changes: make([]pullChange, 0, len(result.Changes)),
			}
			for _, change := range result.Changes {
				item := pullChange{
					Key:       change.Key,
					Deleted:   change.Deleted,
					Rev:       change.Rev,
					UpdatedAt: change.UpdatedAt,
				}
				if !change.Deleted {
					item.Value = json.RawMessage(change.Value)
				}
				resp.Changes = append(resp.Changes, item)
			}
			payload, err := json.Marshal(resp)
			if err != nil {
				slog.Error("encode stream changes", "group", group, "error", err)
				return
			}
			if err := writeStreamEvent(rc, w, "changes", payload); err != nil {
				return
			}
			cursor = next
			continue
		}
		select {
		case <-wake:
		case <-heartbeat.C:
			if err := writeStreamComment(rc, w, "keepalive"); err != nil {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

type pushRequest struct {
	Changes []pushChangeRequest `json:"changes"`
}

type pushChangeRequest struct {
	Key     string          `json:"key"`
	Value   json.RawMessage `json:"value"`
	Deleted bool            `json:"deleted"`
}

type pushResponse struct {
	Group   string           `json:"group"`
	Results []pushResultJSON `json:"results"`
}

type pushResultJSON struct {
	Key       string `json:"key"`
	Rev       int64  `json:"rev"`
	UpdatedAt int64  `json:"updatedAt"`
}

type apiErrorBody struct {
	Error  string `json:"error"`
	Code   string `json:"code,omitempty"`
	Latest *int64 `json:"latest,omitempty"`
	Server string `json:"server,omitempty"`
}

func (s *server) subscribe(group string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.waitMu.Lock()
	if s.waiters[group] == nil {
		s.waiters[group] = make(map[chan struct{}]struct{})
	}
	s.waiters[group][ch] = struct{}{}
	s.waitMu.Unlock()
	return ch, func() {
		s.waitMu.Lock()
		delete(s.waiters[group], ch)
		if len(s.waiters[group]) == 0 {
			delete(s.waiters, group)
		}
		s.waitMu.Unlock()
	}
}

func (s *server) notifyGroup(group string) {
	s.waitMu.Lock()
	for ch := range s.waiters[group] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.waitMu.Unlock()
}

func (s *server) handlePush(w http.ResponseWriter, r *http.Request) {
	group := r.PathValue("group")
	if !validGroup(group) {
		writeAPIError(w, http.StatusBadRequest, "invalid group name")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	dec := json.NewDecoder(r.Body)
	var req pushRequest
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "body must contain a single JSON object")
		return
	}
	if len(req.Changes) > maxChangesPerRequest {
		writeAPIError(w, http.StatusBadRequest, "too many changes in one request")
		return
	}
	changes := make([]store.PushChange, 0, len(req.Changes))
	for i, item := range req.Changes {
		if err := validateKey(item.Key); err != nil {
			writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("changes[%d].key: %v", i, err))
			return
		}
		if item.Deleted {
			if len(item.Value) > 0 {
				writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("changes[%d]: value must be omitted when deleted is true", i))
				return
			}
			changes = append(changes, store.PushChange{Key: item.Key, Deleted: true})
			continue
		}
		if len(item.Value) == 0 {
			writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("changes[%d]: value is required when deleted is false", i))
			return
		}
		var compacted bytes.Buffer
		if err := json.Compact(&compacted, item.Value); err != nil {
			writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("changes[%d]: invalid value", i))
			return
		}
		if compacted.Len() > maxValueBytes {
			writeAPIError(w, http.StatusBadRequest, fmt.Sprintf("changes[%d]: value exceeds %d bytes", i, maxValueBytes))
			return
		}
		changes = append(changes, store.PushChange{Key: item.Key, Value: compacted.String()})
	}
	results, err := s.store.Push(r.Context(), group, changes)
	if err != nil {
		slog.Error("push changes", "group", group, "error", err)
		writeAPIError(w, http.StatusInternalServerError, "failed to store changes")
		return
	}
	if len(results) > 0 {
		s.notifyGroup(group)
	}
	resp := pushResponse{Group: group, Results: make([]pushResultJSON, 0, len(results))}
	for _, result := range results {
		resp.Results = append(resp.Results, pushResultJSON{
			Key:       result.Key,
			Rev:       result.Rev,
			UpdatedAt: result.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func validateKey(key string) error {
	if key == "" {
		return errors.New("must not be empty")
	}
	if len(key) > maxKeyBytes {
		return fmt.Errorf("must be at most %d bytes", maxKeyBytes)
	}
	if strings.HasPrefix(key, reservedPrefix) {
		return fmt.Errorf("prefix %q is reserved", reservedPrefix)
	}
	return nil
}

func parseQueryInt(raw string, def, min, max int64) (int64, error) {
	if raw == "" {
		return def, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < min || value > max {
		return 0, errors.New("out of range")
	}
	return value, nil
}

func etagMatches(header, etag string) bool {
	if header == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		candidate := strings.TrimSpace(part)
		if candidate == "*" {
			return true
		}
		candidate = strings.TrimPrefix(candidate, "W/")
		if candidate == etag {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(value); err != nil {
		slog.Error("write JSON response", "error", err)
	}
}

func writeAPIError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, apiErrorBody{Error: message})
}

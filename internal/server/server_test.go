package server

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"scriptcat-value-sync/internal/config"
	"scriptcat-value-sync/internal/store"
	"scriptcat-value-sync/internal/userscript"
)

func newTestHandler(t *testing.T, configure func(*config.Config)) http.Handler {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "value-sync.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	cfg := config.Config{Token: "secret-token", PollIntervalMS: 5000, LocalWatchIntervalMS: 500}
	if configure != nil {
		configure(&cfg)
	}
	return NewHandler(db, cfg)
}

func doRequest(t *testing.T, handler http.Handler, method, target, token, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeJSONMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode JSON %q: %v", rec.Body.String(), err)
	}
	return out
}

func TestAuth(t *testing.T) {
	handler := newTestHandler(t, nil)

	rec := doRequest(t, handler, http.MethodGet, "/api/v1/groups", "", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}
	if got := decodeJSONMap(t, rec)["error"]; got != "unauthorized" {
		t.Fatalf("error = %v", got)
	}
	if !strings.Contains(rec.Header().Get("WWW-Authenticate"), "Bearer") {
		t.Fatalf("missing WWW-Authenticate header: %q", rec.Header().Get("WWW-Authenticate"))
	}

	for _, token := range []string{"wrong", "secret-token-extra"} {
		rec = doRequest(t, handler, http.MethodGet, "/api/v1/groups", token, "", nil)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("token %q status = %d, want 401", token, rec.Code)
		}
	}

	rec = doRequest(t, handler, http.MethodGet, "/api/v1/groups", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid token status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("content type = %q", got)
	}
	body := decodeJSONMap(t, rec)
	groups, ok := body["groups"].([]any)
	if !ok || len(groups) != 0 {
		t.Fatalf("groups = %#v, want empty array", body["groups"])
	}

	rec = doRequest(t, handler, http.MethodGet, "/api/v1/groups", "", "", map[string]string{"Authorization": "bearer secret-token"})
	if rec.Code != http.StatusOK {
		t.Fatalf("lowercase bearer status = %d", rec.Code)
	}

	rec = doRequest(t, handler, http.MethodGet, "/healthz", "", "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("healthz = %d %q", rec.Code, rec.Body.String())
	}
}

func TestPushPullLifecycle(t *testing.T) {
	handler := newTestHandler(t, nil)
	pushPath := "/api/v1/groups/team/changes"

	rec := doRequest(t, handler, http.MethodPost, pushPath, "secret-token", `{
		"changes": [
			{"key": "greeting", "value": "hello", "deleted": false},
			{"key": "count", "value": 42, "deleted": false},
			{"key": "obj", "value": {"b": 2, "a": [true, null]}, "deleted": false},
			{"key": "nothing", "value": null, "deleted": false},
			{"key": "gone", "value": "bye", "deleted": false},
			{"key": "remove-me", "value": "soon", "deleted": false}
		]
	}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("push status = %d, body = %s", rec.Code, rec.Body.String())
	}
	pushed := decodeJSONMap(t, rec)
	if pushed["group"] != "team" {
		t.Fatalf("push group = %v", pushed["group"])
	}
	results, ok := pushed["results"].([]any)
	if !ok || len(results) != 6 {
		t.Fatalf("push results = %#v", pushed["results"])
	}
	for i, item := range results {
		result := item.(map[string]any)
		if int(result["rev"].(float64)) != i+1 {
			t.Fatalf("result %d rev = %v", i, result["rev"])
		}
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=0&limit=100", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pull status = %d, body = %s", rec.Code, rec.Body.String())
	}
	pull := decodeJSONMap(t, rec)
	if int(pull["cursor"].(float64)) != 6 || int(pull["latest"].(float64)) != 6 || pull["hasMore"] != false {
		t.Fatalf("unexpected pull envelope: %v", pull)
	}
	if got := rec.Header().Get("ETag"); got != `"team-6"` {
		t.Fatalf("ETag = %q, want %q", got, `"team-6"`)
	}
	changes := pull["changes"].([]any)
	if len(changes) != 6 {
		t.Fatalf("changes count = %d", len(changes))
	}
	byKey := map[string]map[string]any{}
	for _, item := range changes {
		change := item.(map[string]any)
		byKey[change["key"].(string)] = change
		if change["deleted"] != false {
			t.Fatalf("change %v should not be deleted", change["key"])
		}
	}
	if byKey["greeting"]["value"] != "hello" || byKey["count"]["value"].(float64) != 42 {
		t.Fatalf("unexpected scalar values: %#v", byKey)
	}
	obj := byKey["obj"]["value"].(map[string]any)
	if obj["b"].(float64) != 2 || len(obj["a"].([]any)) != 2 || obj["a"].([]any)[1] != nil {
		t.Fatalf("unexpected object value: %#v", obj)
	}
	if nothingChange, ok := byKey["nothing"]; !ok || nothingChange["value"] != nil {
		t.Fatalf("null value was not preserved: %#v", byKey["nothing"])
	} else if _, present := nothingChange["value"]; !present {
		t.Fatalf("null value field missing: %#v", nothingChange)
	}

	rec = doRequest(t, handler, http.MethodPost, pushPath, "secret-token", `{
		"changes": [
			{"key": "greeting", "value": "hi", "deleted": false},
			{"key": "gone", "deleted": true}
		]
	}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("second push status = %d, body = %s", rec.Code, rec.Body.String())
	}
	second := decodeJSONMap(t, rec)["results"].([]any)
	if int(second[0].(map[string]any)["rev"].(float64)) != 7 || int(second[1].(map[string]any)["rev"].(float64)) != 8 {
		t.Fatalf("second push revs = %#v", second)
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=6", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("incremental pull status = %d", rec.Code)
	}
	pull = decodeJSONMap(t, rec)
	if int(pull["cursor"].(float64)) != 8 || len(pull["changes"].([]any)) != 2 {
		t.Fatalf("incremental pull = %v", pull)
	}
	incremental := pull["changes"].([]any)
	greeting := incremental[0].(map[string]any)
	if greeting["key"] != "greeting" || greeting["value"] != "hi" || int(greeting["rev"].(float64)) != 7 {
		t.Fatalf("incremental greeting = %#v", greeting)
	}
	gone := incremental[1].(map[string]any)
	if gone["key"] != "gone" || gone["deleted"] != true || int(gone["rev"].(float64)) != 8 {
		t.Fatalf("incremental tombstone = %#v", gone)
	}
	if _, present := gone["value"]; present {
		t.Fatalf("tombstone must not include value: %#v", gone)
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=0&limit=100", "secret-token", "", nil)
	all := decodeJSONMap(t, rec)["changes"].([]any)
	if len(all) != 6 {
		t.Fatalf("full pull should contain 6 current entries, got %d", len(all))
	}
	revs := make([]int, 0, len(all))
	var lastRev int
	for _, item := range all {
		change := item.(map[string]any)
		rev := int(change["rev"].(float64))
		if rev <= lastRev {
			t.Fatalf("changes not ordered by rev: %v then %v", lastRev, rev)
		}
		lastRev = rev
		revs = append(revs, rev)
		if change["key"] == "greeting" && change["value"] != "hi" {
			t.Fatalf("greeting not updated in full pull: %#v", change)
		}
		if change["key"] == "gone" && change["deleted"] != true {
			t.Fatalf("gone should be tombstoned: %#v", change)
		}
	}
	if fmt.Sprint(revs) != "[2 3 4 6 7 8]" {
		t.Fatalf("revs = %v", revs)
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=0&limit=2", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("paged pull status = %d", rec.Code)
	}
	page := decodeJSONMap(t, rec)
	pageChanges := page["changes"].([]any)
	if len(pageChanges) != 2 || page["hasMore"] != true || int(page["cursor"].(float64)) != 3 || int(page["latest"].(float64)) != 8 {
		t.Fatalf("first page envelope = %v", page)
	}
	if rec.Header().Get("ETag") != `"team-3"` {
		t.Fatalf("first page ETag = %q", rec.Header().Get("ETag"))
	}
	if int(pageChanges[0].(map[string]any)["rev"].(float64)) != 2 || int(pageChanges[1].(map[string]any)["rev"].(float64)) != 3 {
		t.Fatalf("first page revs = %#v", pageChanges)
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=3&limit=2", "secret-token", "", nil)
	page = decodeJSONMap(t, rec)
	if len(page["changes"].([]any)) != 2 || page["hasMore"] != true || int(page["cursor"].(float64)) != 6 {
		t.Fatalf("second page = %v", page)
	}
	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=6&limit=2", "secret-token", "", nil)
	page = decodeJSONMap(t, rec)
	if len(page["changes"].([]any)) != 2 || page["hasMore"] != false || int(page["cursor"].(float64)) != 8 {
		t.Fatalf("third page = %v", page)
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=8", "secret-token", "", map[string]string{"If-None-Match": `"team-8"`})
	if rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("conditional pull = %d %q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("ETag") != `"team-8"` {
		t.Fatalf("304 ETag = %q", rec.Header().Get("ETag"))
	}
	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=8", "secret-token", "", map[string]string{"If-None-Match": `W/"team-8"`})
	if rec.Code != http.StatusNotModified {
		t.Fatalf("weak conditional pull = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=8", "secret-token", "", map[string]string{"If-None-Match": `"team-7"`})
	if rec.Code != http.StatusOK {
		t.Fatalf("stale ETag status = %d", rec.Code)
	}

	rec = doRequest(t, handler, http.MethodPost, pushPath, "secret-token", `{"changes":[{"key":"fresh","value":1}]}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("third push status = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=8", "secret-token", "", map[string]string{"If-None-Match": `"team-8"`})
	if rec.Code != http.StatusOK {
		t.Fatalf("new change with old ETag status = %d", rec.Code)
	}
	if rec.Header().Get("ETag") != `"team-9"` {
		t.Fatalf("new ETag = %q", rec.Header().Get("ETag"))
	}

	rec = doRequest(t, handler, http.MethodGet, "/api/v1/groups/other/changes", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty group status = %d", rec.Code)
	}
	empty := decodeJSONMap(t, rec)
	if len(empty["changes"].([]any)) != 0 || int(empty["cursor"].(float64)) != 0 || int(empty["latest"].(float64)) != 0 || empty["hasMore"] != false {
		t.Fatalf("empty group pull = %v", empty)
	}
	if rec.Header().Get("ETag") != `"other-0"` {
		t.Fatalf("empty ETag = %q", rec.Header().Get("ETag"))
	}

	rec = doRequest(t, handler, http.MethodGet, pushPath+"?since=999", "secret-token", "", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("cursor ahead status = %d, body = %s", rec.Code, rec.Body.String())
	}
	conflict := decodeJSONMap(t, rec)
	if conflict["code"] != "cursor_ahead" || int(conflict["latest"].(float64)) != 9 {
		t.Fatalf("cursor ahead body = %v", conflict)
	}
}

func TestPushValidation(t *testing.T) {
	handler := newTestHandler(t, nil)
	base := "/api/v1/groups/ok/changes"

	cases := []struct {
		name   string
		body   string
		status int
	}{
		{"malformed json", `{"changes":[}`, http.StatusBadRequest},
		{"trailing json", `{"changes":[]} {"changes":[]}`, http.StatusBadRequest},
		{"missing changes", `{}`, http.StatusOK},
		{"empty changes", `{"changes":[]}`, http.StatusOK},
		{"empty key", `{"changes":[{"key":"","value":1}]}`, http.StatusBadRequest},
		{"reserved key", `{"changes":[{"key":"__vsync__:state","value":1}]}`, http.StatusBadRequest},
		{"reserved prefix key", `{"changes":[{"key":"__vsync__other","value":1}]}`, http.StatusBadRequest},
		{"long key", `{"changes":[{"key":"` + strings.Repeat("k", maxKeyBytes+1) + `","value":1}]}`, http.StatusBadRequest},
		{"missing value", `{"changes":[{"key":"a"}]}`, http.StatusBadRequest},
		{"deleted with value", `{"changes":[{"key":"a","value":1,"deleted":true}]}`, http.StatusBadRequest},
		{"value too large", `{"changes":[{"key":"a","value":"` + strings.Repeat("x", maxValueBytes) + `"}]}`, http.StatusBadRequest},
		{"too many changes", `{"changes":[` + strings.TrimSuffix(strings.Repeat(`{"key":"k","value":1},`, maxChangesPerRequest+1), ",") + `]}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doRequest(t, handler, http.MethodPost, base, "secret-token", tc.body, nil)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d, body = %s", rec.Code, tc.status, rec.Body.String())
			}
			if tc.status != http.StatusOK {
				if got := decodeJSONMap(t, rec)["error"]; got == "" || got == nil {
					t.Fatalf("expected JSON error, got %q", rec.Body.String())
				}
			}
		})
	}

	rec := doRequest(t, handler, http.MethodGet, base+"?since=0", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pull status = %d", rec.Code)
	}
	pull := decodeJSONMap(t, rec)
	if len(pull["changes"].([]any)) != 0 || int(pull["latest"].(float64)) != 0 {
		t.Fatalf("invalid pushes must not modify state: %v", pull)
	}

	invalidGroups := []string{"-bad", "bad.name", "bad%20name", "a" + strings.Repeat("b", 64)}
	for _, group := range invalidGroups {
		rec = doRequest(t, handler, http.MethodGet, "/api/v1/groups/"+group+"/changes", "secret-token", "", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("group %q pull status = %d, want 400", group, rec.Code)
		}
		rec = doRequest(t, handler, http.MethodPost, "/api/v1/groups/"+group+"/changes", "secret-token", `{"changes":[{"key":"a","value":1}]}`, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("group %q push status = %d, want 400", group, rec.Code)
		}
	}

	rec = doRequest(t, handler, http.MethodGet, base+"?since=-1", "secret-token", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("negative since status = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, base+"?limit=0", "secret-token", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("zero limit status = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, base+"?limit=1001", "secret-token", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("large limit status = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, base+"?since=abc", "secret-token", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad since status = %d", rec.Code)
	}
}

func TestListGroups(t *testing.T) {
	handler := newTestHandler(t, nil)

	doRequest(t, handler, http.MethodPost, "/api/v1/groups/zeta/changes", "secret-token", `{"changes":[
		{"key":"one","value":1},
		{"key":"two","value":"2"}
	]}`, nil)
	doRequest(t, handler, http.MethodPost, "/api/v1/groups/alpha/changes", "secret-token", `{"changes":[{"key":"gone","value":true}]}`, nil)
	doRequest(t, handler, http.MethodPost, "/api/v1/groups/alpha/changes", "secret-token", `{"changes":[{"key":"gone","deleted":true}]}`, nil)

	rec := doRequest(t, handler, http.MethodGet, "/api/v1/groups", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d", rec.Code)
	}
	body := decodeJSONMap(t, rec)
	groups := body["groups"].([]any)
	if len(groups) != 2 {
		t.Fatalf("groups = %#v", groups)
	}
	alpha := groups[0].(map[string]any)
	zeta := groups[1].(map[string]any)
	if alpha["group"] != "alpha" || int(alpha["rev"].(float64)) != 2 || int(alpha["keys"].(float64)) != 0 || int(alpha["tombstones"].(float64)) != 1 {
		t.Fatalf("alpha = %#v", alpha)
	}
	if zeta["group"] != "zeta" || int(zeta["rev"].(float64)) != 2 || int(zeta["keys"].(float64)) != 2 || int(zeta["tombstones"].(float64)) != 0 {
		t.Fatalf("zeta = %#v", zeta)
	}
	if alpha["createdAt"].(float64) <= 0 || alpha["updatedAt"].(float64) <= 0 {
		t.Fatalf("timestamps missing: %#v", alpha)
	}
}

func TestServerIdentityReset(t *testing.T) {
	first := newTestHandler(t, nil)
	rec := doRequest(t, first, http.MethodPost, "/api/v1/groups/team/changes", "secret-token", `{"changes":[{"key":"a","value":1}]}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("first push status = %d", rec.Code)
	}
	rec = doRequest(t, first, http.MethodGet, "/api/v1/groups/team/changes?since=0", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("first pull status = %d", rec.Code)
	}
	firstID, _ := decodeJSONMap(t, rec)["server"].(string)
	if firstID == "" {
		t.Fatal("pull response is missing server identity")
	}
	rec = doRequest(t, first, http.MethodGet, "/api/v1/groups/team/changes?since=0&server="+firstID, "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pull with matching server status = %d, body = %s", rec.Code, rec.Body.String())
	}

	second := newTestHandler(t, nil)
	for i := 0; i < 3; i++ {
		rec = doRequest(t, second, http.MethodPost, "/api/v1/groups/team/changes", "secret-token", `{"changes":[{"key":"remote-`+fmt.Sprint(i)+`","value":`+fmt.Sprint(i)+`}]}`, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("second push %d status = %d", i, rec.Code)
		}
	}
	rec = doRequest(t, second, http.MethodGet, "/api/v1/groups/team/changes?since=0", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("second pull status = %d", rec.Code)
	}
	secondID, _ := decodeJSONMap(t, rec)["server"].(string)
	if secondID == "" || secondID == firstID {
		t.Fatalf("second server identity = %q, first = %q", secondID, firstID)
	}

	rec = doRequest(t, second, http.MethodGet, "/api/v1/groups/team/changes?since=1&server="+firstID, "secret-token", "", map[string]string{"If-None-Match": `"team-1"`})
	if rec.Code != http.StatusConflict {
		t.Fatalf("stale server identity status = %d, want 409, body = %s", rec.Code, rec.Body.String())
	}
	conflict := decodeJSONMap(t, rec)
	if conflict["code"] != "server_reset" || conflict["server"] != secondID {
		t.Fatalf("stale server conflict body = %v", conflict)
	}

	rec = doRequest(t, second, http.MethodGet, "/api/v1/groups/team/changes?since=1&server="+secondID, "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("current server pull status = %d", rec.Code)
	}
	if got := int(decodeJSONMap(t, rec)["cursor"].(float64)); got != 3 {
		t.Fatalf("cursor = %d, want 3", got)
	}

	rec = doRequest(t, second, http.MethodGet, "/api/v1/groups/team/changes?since=4&server="+secondID, "secret-token", "", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("ahead cursor status = %d, want 409", rec.Code)
	}
	if code := decodeJSONMap(t, rec)["code"]; code != "cursor_ahead" {
		t.Fatalf("ahead cursor code = %v", code)
	}
}

func TestUserscriptRendering(t *testing.T) {
	handler := newTestHandler(t, func(cfg *config.Config) {
		cfg.PublicURL = "https://sync.example.com"
		cfg.PollIntervalMS = 7000
		cfg.LocalWatchIntervalMS = 250
	})
	rec := doRequest(t, handler, http.MethodGet, "/g/my-group/sync.user.js", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("userscript status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/javascript") {
		t.Fatalf("content type = %q", ct)
	}
	body := rec.Body.String()
	required := []string{
		"// ==UserScript==",
		"// @version      " + userscript.Version,
		"// @name         ScriptCat Value Sync (my-group)",
		"// @background",
		"// @storageName  vsync-my-group",
		"// @downloadURL  https://sync.example.com/g/my-group/sync.user.js",
		"// @updateURL    https://sync.example.com/g/my-group/sync.user.js",
		"// @connect      sync.example.com",
		"// @connect      *",
		`const GROUP = "my-group";`,
		`const STORAGE_NAME = "vsync-my-group";`,
		`const DEFAULT_SERVER = "https://sync.example.com";`,
		"const POLL_INTERVAL_MS = 7000;",
		"const LOCAL_WATCH_INTERVAL_MS = 250;",
		"return new Promise((resolve, reject) => {",
		"// ==/UserScript==",
	}
	for _, want := range required {
		if !strings.Contains(body, want) {
			t.Fatalf("userscript missing %q", want)
		}
	}
	if strings.Contains(body, "secret-token") {
		t.Fatal("userscript must not contain the API token")
	}
	if strings.Contains(body, "{{") || strings.Contains(body, "}}") {
		t.Fatal("userscript contains unresolved template markers")
	}

	rec = doRequest(t, handler, http.MethodGet, "/sync.user.js", "", "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `const GROUP = "default";`) {
		t.Fatalf("default engine = %d", rec.Code)
	}
	rec = doRequest(t, handler, http.MethodGet, "/sync.user.js?group=team", "", "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `const GROUP = "team";`) || !strings.Contains(rec.Body.String(), "// @storageName  vsync-team") {
		t.Fatalf("query engine = %d", rec.Code)
	}

	for _, bad := range []string{"/g/-bad/sync.user.js", "/g/bad.name/sync.user.js", "/sync.user.js?group=bad%20name", "/g/" + strings.Repeat("a", 65) + "/sync.user.js"} {
		rec = doRequest(t, handler, http.MethodGet, bad, "", "", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad group %q status = %d, want 400", bad, rec.Code)
		}
	}
}

func TestUserscriptBaseURLDerivation(t *testing.T) {
	handler := newTestHandler(t, nil)

	req := httptest.NewRequest(http.MethodGet, "http://sync.local:8080/g/team/sync.user.js", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `const DEFAULT_SERVER = "http://sync.local:8080";`) {
		t.Fatalf("default server not derived from request host")
	}
	if !strings.Contains(body, "// @downloadURL  http://sync.local:8080/g/team/sync.user.js") {
		t.Fatalf("download URL not derived from request host")
	}
	if !strings.Contains(body, "// @connect      sync.local") {
		t.Fatalf("connect host not derived from request host")
	}

	req = httptest.NewRequest(http.MethodGet, "http://internal:8080/g/team/sync.user.js", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Host", "sync.example.com")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("forwarded status = %d", rec.Code)
	}
	body = rec.Body.String()
	if !strings.Contains(body, `const DEFAULT_SERVER = "https://sync.example.com";`) {
		t.Fatalf("forwarded headers not used")
	}
	if !strings.Contains(body, "// @connect      sync.example.com") {
		t.Fatalf("forwarded connect host missing")
	}

	req = httptest.NewRequest(http.MethodGet, "http://internal:8080/g/team/sync.user.js", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Host", "evil.example/path")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("hostile forwarded status = %d", rec.Code)
	}
	body = rec.Body.String()
	if !strings.Contains(body, `const DEFAULT_SERVER = "https://internal:8080";`) || strings.Contains(body, "evil.example") {
		t.Fatalf("invalid forwarded host was accepted")
	}
}

func TestLandingPages(t *testing.T) {
	handler := newTestHandler(t, func(cfg *config.Config) {
		cfg.PublicURL = "https://sync.example.com"
	})
	rec := doRequest(t, handler, http.MethodGet, "/", "", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("landing status = %d", rec.Code)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("landing content type = %q", rec.Header().Get("Content-Type"))
	}
	if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "default-src 'none'") {
		t.Fatalf("landing CSP missing")
	}
	body := rec.Body.String()
	for _, want := range []string{"Group: <code>default</code>", "/g/default/sync.user.js", "@storageName vsync-default"} {
		if !strings.Contains(body, want) {
			t.Fatalf("landing missing %q", want)
		}
	}

	for _, path := range []string{"/g/team", "/g/team/"} {
		rec = doRequest(t, handler, http.MethodGet, path, "", "", nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d", path, rec.Code)
		}
		body = rec.Body.String()
		if !strings.Contains(body, "Group: <code>team</code>") || !strings.Contains(body, "/g/team/sync.user.js") || !strings.Contains(body, "@storageName vsync-team") {
			t.Fatalf("%s body missing group details", path)
		}
	}

	rec = doRequest(t, handler, http.MethodGet, "/g/-bad", "", "", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid group landing status = %d", rec.Code)
	}
}

func TestLongPoll(t *testing.T) {
	handler := newTestHandler(t, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client := &http.Client{Timeout: 5 * time.Second}
	pullURL := srv.URL + "/api/v1/groups/team/changes"

	start := time.Now()
	waitDone := make(chan *http.Response, 1)
	waitErr := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodGet, pullURL+"?since=0&wait=5000", nil)
		req.Header.Set("Authorization", "Bearer secret-token")
		req.Header.Set("If-None-Match", `"team-0"`)
		resp, err := client.Do(req)
		if err != nil {
			waitErr <- err
			return
		}
		waitDone <- resp
	}()
	select {
	case resp := <-waitDone:
		resp.Body.Close()
		t.Fatal("long poll returned before a change arrived")
	case err := <-waitErr:
		t.Fatalf("long poll request: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	pushRec := doRequest(t, handler, http.MethodPost, "/api/v1/groups/team/changes", "secret-token", `{"changes":[{"key":"greeting","value":"hello"}]}`, nil)
	if pushRec.Code != http.StatusOK {
		t.Fatalf("push status = %d, body = %s", pushRec.Code, pushRec.Body.String())
	}
	select {
	case resp := <-waitDone:
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("woken long poll status = %d, want 200", resp.StatusCode)
		}
		if resp.Header.Get("ETag") != `"team-1"` {
			t.Fatalf("woken long poll ETag = %q", resp.Header.Get("ETag"))
		}
		var body map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode woken long poll: %v", err)
		}
		changes, _ := body["changes"].([]any)
		if len(changes) != 1 || changes[0].(map[string]any)["key"] != "greeting" {
			t.Fatalf("woken long poll changes = %#v", body["changes"])
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("long poll wake took %v", elapsed)
		}
	case err := <-waitErr:
		t.Fatalf("long poll request: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("long poll did not wake after push")
	}

	timeoutStart := time.Now()
	req, err := http.NewRequest(http.MethodGet, pullURL+"?since=1&wait=50", nil)
	if err != nil {
		t.Fatalf("new timeout request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer secret-token")
	req.Header.Set("If-None-Match", `"team-1"`)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("timeout long poll: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotModified {
		t.Fatalf("timed out long poll status = %d, want 304", resp.StatusCode)
	}
	if elapsed := time.Since(timeoutStart); elapsed < 40*time.Millisecond {
		t.Fatalf("long poll returned after %v, expected to wait for timeout", elapsed)
	}

	for _, query := range []string{"?since=1&wait=-1", "?since=1&wait=abc"} {
		rec := doRequest(t, handler, http.MethodGet, "/api/v1/groups/team/changes"+query, "secret-token", "", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d, want 400", query, rec.Code)
		}
	}
}

func nextSSEEvent(t *testing.T, reader *bufio.Reader) (string, string) {
	t.Helper()
	event := ""
	var data []string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE line: %v", err)
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event != "" || len(data) > 0 {
				return event, strings.Join(data, "\n")
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			return "comment", strings.TrimSpace(strings.TrimPrefix(line, ":"))
		}
		if strings.HasPrefix(line, "event:") {
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
}

func openStream(t *testing.T, client *http.Client, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new stream request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer secret-token")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("stream request: %v", err)
	}
	t.Cleanup(func() {
		resp.Body.Close()
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("stream content type = %q", ct)
	}
	return resp
}

func TestStream(t *testing.T) {
	handler := newTestHandler(t, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client := &http.Client{}

	resp := openStream(t, client, srv.URL+"/api/v1/groups/team/stream?since=0")
	if got := resp.Header.Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q", got)
	}
	reader := bufio.NewReader(resp.Body)
	if event, comment := nextSSEEvent(t, reader); event != "comment" || comment != "connected" {
		t.Fatalf("initial stream frame = %q %q", event, comment)
	}

	pushRec := doRequest(t, handler, http.MethodPost, "/api/v1/groups/team/changes", "secret-token", `{"changes":[{"key":"greeting","value":"hello"}]}`, nil)
	if pushRec.Code != http.StatusOK {
		t.Fatalf("push status = %d, body = %s", pushRec.Code, pushRec.Body.String())
	}
	event, data := nextSSEEvent(t, reader)
	if event != "changes" {
		t.Fatalf("first stream event = %q %q", event, data)
	}
	var pull map[string]any
	if err := json.Unmarshal([]byte(data), &pull); err != nil {
		t.Fatalf("decode stream event: %v", err)
	}
	changes, _ := pull["changes"].([]any)
	if len(changes) != 1 || changes[0].(map[string]any)["key"] != "greeting" || int(pull["cursor"].(float64)) != 1 {
		t.Fatalf("stream changes = %#v", pull)
	}

	pushRec = doRequest(t, handler, http.MethodPost, "/api/v1/groups/team/changes", "secret-token", `{"changes":[{"key":"count","value":2}]}`, nil)
	if pushRec.Code != http.StatusOK {
		t.Fatalf("second push status = %d", pushRec.Code)
	}
	event, data = nextSSEEvent(t, reader)
	if event != "changes" {
		t.Fatalf("second stream event = %q %q", event, data)
	}
	if err := json.Unmarshal([]byte(data), &pull); err != nil {
		t.Fatalf("decode second stream event: %v", err)
	}
	if int(pull["cursor"].(float64)) != 2 || len(pull["changes"].([]any)) != 1 {
		t.Fatalf("second stream changes = %#v", pull)
	}

	ahead := openStream(t, client, srv.URL+"/api/v1/groups/team/stream?since=99")
	aheadReader := bufio.NewReader(ahead.Body)
	if event, comment := nextSSEEvent(t, aheadReader); event != "comment" || comment != "connected" {
		t.Fatalf("ahead initial frame = %q %q", event, comment)
	}
	event, data = nextSSEEvent(t, aheadReader)
	if event != "reset" || !strings.Contains(data, `"cursor_ahead"`) {
		t.Fatalf("ahead stream reset = %q %q", event, data)
	}

	identity := openStream(t, client, srv.URL+"/api/v1/groups/team/stream?since=0&server=wrong")
	identityReader := bufio.NewReader(identity.Body)
	if event, comment := nextSSEEvent(t, identityReader); event != "comment" || comment != "connected" {
		t.Fatalf("identity initial frame = %q %q", event, comment)
	}
	event, data = nextSSEEvent(t, identityReader)
	if event != "reset" || !strings.Contains(data, `"server_reset"`) {
		t.Fatalf("identity stream reset = %q %q", event, data)
	}

	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/api/v1/groups/team/stream?since=-1", http.StatusBadRequest},
		{"/api/v1/groups/team/stream?limit=0", http.StatusBadRequest},
		{"/api/v1/groups/-bad/stream", http.StatusBadRequest},
	} {
		rec := doRequest(t, handler, http.MethodGet, tc.path, "secret-token", "", nil)
		if rec.Code != tc.status {
			t.Fatalf("%s status = %d, want %d", tc.path, rec.Code, tc.status)
		}
	}
}

func TestStreamHeartbeat(t *testing.T) {
	oldInterval := streamHeartbeatInterval
	streamHeartbeatInterval = 30 * time.Millisecond
	t.Cleanup(func() { streamHeartbeatInterval = oldInterval })

	handler := newTestHandler(t, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	resp := openStream(t, &http.Client{}, srv.URL+"/api/v1/groups/team/stream?since=0")
	reader := bufio.NewReader(resp.Body)
	if event, comment := nextSSEEvent(t, reader); event != "comment" || comment != "connected" {
		t.Fatalf("initial stream frame = %q %q", event, comment)
	}
	if event, comment := nextSSEEvent(t, reader); event != "comment" || comment != "keepalive" {
		t.Fatalf("heartbeat frame = %q %q", event, comment)
	}
}

func TestServerErrorPaths(t *testing.T) {
	handler := newTestHandler(t, nil)
	db, err := store.Open(filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	cfg := config.Config{Token: "secret-token", PollIntervalMS: 5000, LocalWatchIntervalMS: 500}
	closedHandler := NewHandler(db, cfg)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/api/v1/groups", ""},
		{http.MethodGet, "/api/v1/groups/team/changes", ""},
		{http.MethodPost, "/api/v1/groups/team/changes", `{"changes":[{"key":"a","value":1}]}`},
	} {
		rec := doRequest(t, closedHandler, tc.method, tc.path, "secret-token", tc.body, nil)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("%s %s status = %d, want 500", tc.method, tc.path, rec.Code)
		}
		if got := decodeJSONMap(t, rec)["error"]; got == "" || got == nil {
			t.Fatalf("%s %s missing error body", tc.method, tc.path)
		}
	}

	rec := doRequest(t, handler, http.MethodGet, "/api/v1/groups/team/changes?since=0", "secret-token", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy handler status = %d", rec.Code)
	}
}

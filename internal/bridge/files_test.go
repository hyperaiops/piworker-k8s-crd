package bridge

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// newFileTestServer builds a Server with a temp workspace and returns it plus a
// mux wired like ListenAndServe's file routes.
func newFileTestServer(t *testing.T) (*Server, *http.ServeMux, string) {
	t.Helper()
	ws := t.TempDir()
	agent := func(ctx context.Context, _ []string) (Agent, error) { return newFakeAgent(false), nil }
	srv := newTestServer(t, agent, "tok", func(c *Config) { c.WorkspaceDir = ws })
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/tree", srv.handleTree)
	mux.HandleFunc("/v1/files", srv.handleFiles)
	mux.HandleFunc("/v1/file/write", srv.handleFileWrite)
	mux.HandleFunc("/v1/template", srv.handleTemplate)
	mux.HandleFunc("/v1/sessions", srv.handleSessions)
	mux.HandleFunc("GET /v1/sessions/{id}", srv.handleSessionMessages)
	return srv, mux, ws
}

func doReq(t *testing.T, mux *http.ServeMux, method, target string, body io.Reader, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, body)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestFileEndpointsRequireAuth(t *testing.T) {
	_, mux, _ := newFileTestServer(t)
	for _, target := range []string{"/v1/tree", "/v1/files?paths=a", "/v1/file/write", "/v1/template"} {
		rec := doReq(t, mux, http.MethodGet, target, nil, "")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s without token = %d, want 401", target, rec.Code)
		}
	}
}

func TestTreeIgnoresDepsAndListsSource(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	os.MkdirAll(filepath.Join(ws, "node_modules", "pkg"), 0o755)
	os.WriteFile(filepath.Join(ws, "node_modules", "pkg", "index.js"), []byte("x"), 0o644)
	os.MkdirAll(filepath.Join(ws, "lost+found"), 0o755) // ext4 volume artifact
	os.MkdirAll(filepath.Join(ws, "src"), 0o755)
	os.WriteFile(filepath.Join(ws, "src", "app.ts"), []byte("hello"), 0o644)
	os.WriteFile(filepath.Join(ws, ".env"), []byte("SECRET=1"), 0o644)
	os.WriteFile(filepath.Join(ws, ".env.local"), []byte("OK=1"), 0o644)

	rec := doReq(t, mux, http.MethodGet, "/v1/tree", nil, "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("tree = %d, want 200: %s", rec.Code, rec.Body)
	}
	var out struct {
		Entries []treeEntry `json:"entries"`
	}
	json.Unmarshal(rec.Body.Bytes(), &out)
	paths := map[string]bool{}
	for _, e := range out.Entries {
		paths[e.Path] = true
	}
	if !paths["src/app.ts"] || !paths["src"] || !paths[".env.local"] {
		t.Fatalf("tree missing source entries: %v", paths)
	}
	if paths["node_modules"] || paths["node_modules/pkg/index.js"] || paths[".env"] || paths["lost+found"] {
		t.Fatalf("tree leaked ignored entries: %v", paths)
	}
}

func TestFilesReadAndPathSafety(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	os.WriteFile(filepath.Join(ws, "a.txt"), []byte("alpha"), 0o644)
	rec := doReq(t, mux, http.MethodGet, "/v1/files?paths=a.txt", nil, "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("files = %d, want 200", rec.Code)
	}
	var out struct {
		Files []fileContent `json:"files"`
	}
	json.Unmarshal(rec.Body.Bytes(), &out)
	if len(out.Files) != 1 || out.Files[0].Contents != "alpha" || out.Files[0].Encoding != "utf-8" {
		t.Fatalf("unexpected files payload: %+v", out.Files)
	}
	// traversal + ignored segment rejected
	for _, bad := range []string{"../x", "node_modules/y", "/abs"} {
		rec := doReq(t, mux, http.MethodGet, "/v1/files?paths="+bad, nil, "tok")
		if rec.Code == http.StatusOK {
			t.Fatalf("path %q should be rejected", bad)
		}
	}
}

func TestFileWriteAndReadBack(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	body, _ := json.Marshal(writeRequest{Path: "sub/new.ts", Encoding: "utf-8", Contents: "export const x = 1"})
	rec := doReq(t, mux, http.MethodPost, "/v1/file/write", bytes.NewReader(body), "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("write = %d: %s", rec.Code, rec.Body)
	}
	data, err := os.ReadFile(filepath.Join(ws, "sub", "new.ts"))
	if err != nil || string(data) != "export const x = 1" {
		t.Fatalf("written file mismatch: %v %q", err, data)
	}
	// write into ignored dir must fail
	body2, _ := json.Marshal(writeRequest{Path: "node_modules/evil.js", Encoding: "utf-8", Contents: "x"})
	rec2 := doReq(t, mux, http.MethodPost, "/v1/file/write", bytes.NewReader(body2), "tok")
	if rec2.Code == http.StatusOK {
		t.Fatalf("write into node_modules should fail")
	}
}

func TestTemplateInitAndNotEmptyGuard(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	content := []byte("# readme")
	tw.WriteHeader(&tar.Header{Name: "README.md", Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg})
	tw.Write(content)
	tw.WriteHeader(&tar.Header{Name: "src/main.ts", Mode: 0o644, Size: 2, Typeflag: tar.TypeReg})
	tw.Write([]byte("hi"))
	// zip-slip attempt should be skipped, not abort
	tw.WriteHeader(&tar.Header{Name: "../evil", Mode: 0o644, Size: 1, Typeflag: tar.TypeReg})
	tw.Write([]byte("x"))
	tw.Close()
	gz.Close()

	rec := doReq(t, mux, http.MethodPost, "/v1/template", bytes.NewReader(buf.Bytes()), "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("template = %d: %s", rec.Code, rec.Body)
	}
	if _, err := os.Stat(filepath.Join(ws, "README.md")); err != nil {
		t.Fatalf("README not extracted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(ws, "src", "main.ts")); err != nil {
		t.Fatalf("nested file not extracted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(ws), "evil")); !os.IsNotExist(err) {
		t.Fatalf("zip-slip escaped workspace")
	}
	// second init over non-empty workspace must 409
	rec2 := doReq(t, mux, http.MethodPost, "/v1/template", bytes.NewReader(buf.Bytes()), "tok")
	if rec2.Code != http.StatusConflict {
		t.Fatalf("re-init = %d, want 409", rec2.Code)
	}
}

func writeSessionFile(t *testing.T, ws, dirName, fileName, cwd string) {
	t.Helper()
	dir := filepath.Join(ws, ".pi", "agent", "sessions", dirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	header := `{"type":"session","cwd":` + strconv.Quote(cwd) + `}`
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte(header+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestSessionsListsOnlyOwnedSessionsNewestFirst(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	dirName := escapedWorkspaceDirName(filepath.Clean(ws))
	writeSessionFile(t, ws, dirName, "2026-12-01T01-02-03-456Z_01a21191-4429-7db7-9e60-755416e40aa6.jsonl", filepath.Clean(ws))
	writeSessionFile(t, ws, dirName, "2026-12-02T04-05-06-789Z_22b32292-5530-8ec8-0f71-866527f51bb7.jsonl", filepath.Clean(ws))
	// Foreign cwd: must be excluded even inside the correctly named directory.
	writeSessionFile(t, ws, dirName, "2026-12-03T07-08-09-000Z_33c43393-6641-9fd9-1082-977638062cc8.jsonl", "/home/other/project")
	// Malformed names and foreign directories: ignored.
	writeSessionFile(t, ws, dirName, "not-a-session.jsonl", filepath.Clean(ws))
	writeSessionFile(t, ws, "--tmp--", "2026-12-02T04-05-06-789Z_44d544a4-7752-0ae0-2193-a48749173dd9.jsonl", filepath.Clean(ws))

	rec := doReq(t, mux, http.MethodGet, "/v1/sessions", nil, "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/sessions = %d: %s", rec.Code, rec.Body)
	}
	var body struct {
		Sessions []sessionEntry `json:"sessions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Sessions) != 2 {
		t.Fatalf("sessions = %+v, want exactly the 2 owned sessions", body.Sessions)
	}
	if body.Sessions[0].ID != "22b32292-5530-8ec8-0f71-866527f51bb7" || body.Sessions[1].ID != "01a21191-4429-7db7-9e60-755416e40aa6" {
		t.Fatalf("order = %+v, want newest first", body.Sessions)
	}
}

func TestSessionsEmptyWhenDirectoryMissing(t *testing.T) {
	_, mux, _ := newFileTestServer(t)
	rec := doReq(t, mux, http.MethodGet, "/v1/sessions", nil, "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/sessions = %d: %s", rec.Code, rec.Body)
	}
	var body struct {
		Sessions []sessionEntry `json:"sessions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Sessions) != 0 {
		t.Fatalf("sessions = %+v, want empty", body.Sessions)
	}
}

func TestSessionsRequiresAuth(t *testing.T) {
	_, mux, _ := newFileTestServer(t)
	rec := doReq(t, mux, http.MethodGet, "/v1/sessions", nil, "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("/v1/sessions without token = %d, want 401", rec.Code)
	}
}

func TestSessionMessagesReturnsTranscript(t *testing.T) {
	_, mux, ws := newFileTestServer(t)
	dirName := escapedWorkspaceDirName(filepath.Clean(ws))
	dir := filepath.Join(ws, ".pi", "agent", "sessions", dirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	id := "01a21191-4429-7db7-9e60-755416e40aa6"
	content := `{"type":"session","version":3,"id":"` + id + `","cwd":` + strconv.Quote(filepath.Clean(ws)) + `}
{"type":"model_change","provider":"litellm","modelId":"m"}
{"type":"message","id":"a1","message":{"role":"user","content":[{"type":"text","text":"帮我做一个首页"}]}}
{"type":"message","id":"a2","message":{"role":"assistant","content":[{"type":"thinking","thinking":"internal chain"},{"type":"text","text":"好的，开始创建"},{"type":"text","text":"完成"}]}}
{"type":"message","id":"a3","message":{"role":"user","content":[{"type":"text","text":"  "}]}}
`
	if err := os.WriteFile(filepath.Join(dir, "2026-12-01T01-02-03-456Z_"+id+".jsonl"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	rec := doReq(t, mux, http.MethodGet, "/v1/sessions/"+id, nil, "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/sessions/{id} = %d: %s", rec.Code, rec.Body)
	}
	var body struct {
		Messages []sessionMessage `json:"messages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Messages) != 2 {
		t.Fatalf("messages = %+v, want 2 (user + assistant; empty-text user dropped)", body.Messages)
	}
	if body.Messages[0].Role != "user" || body.Messages[0].Text != "帮我做一个首页" {
		t.Fatalf("first message = %+v", body.Messages[0])
	}
	if body.Messages[1].Role != "assistant" || body.Messages[1].Text != "好的，开始创建\n完成" {
		t.Fatalf("assistant message = %+v, want text parts joined, thinking excluded", body.Messages[1])
	}

	// Unknown id and foreign-cwd file both 404.
	rec = doReq(t, mux, http.MethodGet, "/v1/sessions/11111111-2222-3333-4444-555555555555", nil, "tok")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown id = %d, want 404", rec.Code)
	}
	writeSessionFile(t, ws, dirName, "2026-12-02T04-05-06-789Z_22b32292-5530-8ec8-0f71-866527f51bb7.jsonl", "/home/other/project")
	rec = doReq(t, mux, http.MethodGet, "/v1/sessions/22b32292-5530-8ec8-0f71-866527f51bb7", nil, "tok")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("foreign session = %d, want 404 (indistinguishable from missing)", rec.Code)
	}
	rec = doReq(t, mux, http.MethodGet, "/v1/sessions/"+id, nil, "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("without token = %d, want 401", rec.Code)
	}
}

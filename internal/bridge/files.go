package bridge

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

// File endpoints serving the agent workspace (the Longhorn PVC) to the web IDE so
// the IDE needs no volume of its own:
//   GET  /v1/tree        — metadata-only recursive listing (no file contents)
//   GET  /v1/files?paths — batch-read file contents (utf-8 or base64)
//   POST /v1/file/write  — controlled single-file write (attachments, editor saves)
//   POST /v1/template    — initialise an empty workspace from a tar.gz upload
//
// All require the same bearer token as /v1/rpc. The ignore rules mirror the web
// IDE's builder (paths.ts) so the tree the IDE builds from matches what the agent
// sees: node_modules/.next/dist/build/out/.git/.pi and .env* (except .env.local)
// are never listed, read, or written through these endpoints.

const defaultMaxFileBytes = 10 * 1024 * 1024 // 10 MiB

var ignoredNames = map[string]struct{}{
	".git": {}, "node_modules": {}, ".next": {}, "dist": {}, "build": {},
	"out": {}, ".DS_Store": {}, ".pi": {},
	// ext4 creates lost+found at the root of every freshly formatted volume
	// (e.g. the Longhorn PVC). It is filesystem metadata, not workspace content —
	// excluded from the tree and from the template "workspace is empty" check.
	"lost+found": {},
}

func isIgnoredName(name string) bool {
	if _, ok := ignoredNames[name]; ok {
		return true
	}
	if name == ".env" {
		return true
	}
	if strings.HasPrefix(name, ".env.") && name != ".env.local" {
		return true
	}
	return false
}

func (s *Server) maxFileBytes() int64 {
	if s.cfg.MaxFileBytes > 0 {
		return s.cfg.MaxFileBytes
	}
	return defaultMaxFileBytes
}

// resolveWorkspacePath maps a client-supplied relative path to a safe absolute
// path inside WorkspaceDir. It rejects absolute paths, "..", ignored segments,
// and anything escaping the workspace root.
func (s *Server) resolveWorkspacePath(rel string) (string, error) {
	if rel == "" {
		return "", errors.New("empty path")
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") {
		return "", fmt.Errorf("absolute path not allowed: %q", rel)
	}
	clean := filepath.Clean(rel)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("path escapes workspace: %q", rel)
	}
	for _, seg := range strings.Split(filepath.ToSlash(clean), "/") {
		if isIgnoredName(seg) {
			return "", fmt.Errorf("path segment %q is not allowed", seg)
		}
	}
	root := filepath.Clean(s.cfg.WorkspaceDir)
	abs := filepath.Join(root, clean)
	if abs != root && !strings.HasPrefix(abs, root+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes workspace: %q", rel)
	}
	return abs, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

// authFile is the shared gate for the file endpoints: bearer token, no Origin
// restriction (these are server-to-server calls from the web IDE, not browser).
func (s *Server) authFile(w http.ResponseWriter, r *http.Request) bool {
	return s.authenticate(w, r)
}

// --- /v1/tree ---------------------------------------------------------------

type treeEntry struct {
	Path string `json:"path"`          // slash-separated, relative to workspace root
	Size int64  `json:"size"`          // bytes
	Hash string `json:"hash"`          // sha256 of contents (hex)
	Dir  bool   `json:"dir,omitempty"` // true for directories
}

// handleTree lists the workspace recursively, metadata only. It enforces the
// ignore rules and skips symlinks and non-regular files, mirroring the IDE's
// builder so revisions computed on either side agree.
func (s *Server) handleTree(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	root := filepath.Clean(s.cfg.WorkspaceDir)
	var entries []treeEntry
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		if rel == "." {
			return nil
		}
		name := d.Name()
		if isIgnoredName(name) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil // reject symlinks, same as the IDE builder
		}
		slash := filepath.ToSlash(rel)
		if d.IsDir() {
			entries = append(entries, treeEntry{Path: slash, Dir: true})
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		h, herr := hashFile(p)
		if herr != nil {
			return herr
		}
		entries = append(entries, treeEntry{Path: slash, Size: info.Size(), Hash: h})
		return nil
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "TREE_FAILED", "无法读取工作区文件树。")
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "entries": entries})
}

func hashFile(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// --- /v1/sessions -------------------------------------------------------------
//
// Session listing is deliberately NOT part of /v1/tree or /v1/files: those
// endpoints exclude .pi (it holds agent credentials like auth.json), and
// widening them would leak it. This endpoint reads only Pi session files from
// the one deterministic directory Pi writes for this pod
// (.pi/agent/sessions/--<escaped-workspace-cwd>--/) and exposes just the
// session id + start timestamp, after verifying each file's recorded cwd
// belongs to THIS workspace.

var sessionFilePattern = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-\d{3}Z)_([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\.jsonl$`)

type sessionEntry struct {
	ID        string `json:"id"`
	StartedAt string `json:"startedAt"`
	// Summary is the first user message of the session, trimmed — so the web
	// IDE's history list can show what the conversation was about instead of a
	// bare timestamp. Empty for sessions without user messages yet.
	Summary string `json:"summary,omitempty"`
}

// handleSessions lists this workspace's persisted Pi sessions, newest first.
// Files whose first JSONL record does not reference the workspace root are
// excluded — ownership is verified from file content, never assumed from the
// directory name, so a hand-planted file cannot resurrect a foreign session.
func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	root := filepath.Clean(s.cfg.WorkspaceDir)
	dir := filepath.Join(root, ".pi", "agent", "sessions", escapedWorkspaceDirName(root))
	dirents, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "sessions": []sessionEntry{}})
			return
		}
		writeErr(w, http.StatusInternalServerError, "SESSIONS_FAILED", "无法读取会话列表。")
		return
	}
	type candidate struct {
		id, startedAt, path string
	}
	var candidates []candidate
	for _, d := range dirents {
		if d.IsDir() {
			continue
		}
		m := sessionFilePattern.FindStringSubmatch(d.Name())
		if m == nil {
			continue
		}
		candidates = append(candidates, candidate{id: m[2], startedAt: m[1], path: filepath.Join(dir, d.Name())})
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].startedAt > candidates[j].startedAt })
	sessions := make([]sessionEntry, 0, len(candidates))
	for _, c := range candidates {
		if owned, summary := sessionFileSummary(c.path, root); owned {
			sessions = append(sessions, sessionEntry{ID: c.id, StartedAt: c.startedAt, Summary: summary})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "sessions": sessions})
}

// sessionSummaryMaxLen bounds the returned summary (runes, not bytes) so a
// pasted file dump in the first message can never bloat the listing.
const sessionSummaryMaxLen = 80

// sessionFileSummary reads the first 64 KiB of a session file, verifies the
// header cwd belongs to the workspace, and extracts the first user message
// text as a one-line summary. Lines are scanned without allocations beyond the
// read buffer; multi-part messages use their first text part.
func sessionFileSummary(path, workspaceRoot string) (bool, string) {
	f, err := os.Open(path)
	if err != nil {
		return false, ""
	}
	defer f.Close()
	buf := make([]byte, 64<<10)
	n, _ := f.Read(buf)
	if n == 0 {
		return false, ""
	}
	lines := strings.Split(string(buf[:n]), "\n")
	var header struct {
		Cwd string `json:"cwd"`
	}
	if json.Unmarshal([]byte(lines[0]), &header) != nil || filepath.Clean(header.Cwd) != workspaceRoot {
		return false, ""
	}
	for _, line := range lines[1:] {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var entry struct {
			Type    string `json:"type"`
			Message struct {
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal([]byte(line), &entry) != nil {
			// Tolerate a truncated tail (pod killed mid-write): stop scanning
			// rather than failing the whole file.
			break
		}
		if entry.Type != "message" || entry.Message.Role != "user" {
			continue
		}
		for _, part := range entry.Message.Content {
			if part.Type == "text" && strings.TrimSpace(part.Text) != "" {
				return true, oneLine(part.Text, sessionSummaryMaxLen)
			}
		}
		return true, ""
	}
	return true, ""
}

// oneLine collapses whitespace and truncates to max runes with an ellipsis.
func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(s), " ")
	runes := []rune(s)
	if len(runes) > max {
		return string(runes[:max-1]) + "…"
	}
	return s
}

// --- /v1/sessions/{id} --------------------------------------------------------

type sessionMessage struct {
	Role string `json:"role"` // "user" | "assistant"
	Text string `json:"text"`
}

// sessionMessagesCap bounds the transcript returned for one session so a huge
// history can never exhaust bridge memory; the IDE shows the most recent part.
const sessionMessagesCap = 500

// handleSessionMessages returns the user/assistant transcript of one session.
// The id must name a file inside this workspace's session directory that also
// passes the cwd ownership check — same rules as the listing.
func (s *Server) handleSessionMessages(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	id := r.PathValue("id")
	if !uuidPattern.MatchString(id) {
		writeErr(w, http.StatusBadRequest, "BAD_SESSION_ID", "无效的会话 ID。")
		return
	}
	root := filepath.Clean(s.cfg.WorkspaceDir)
	dir := filepath.Join(root, ".pi", "agent", "sessions", escapedWorkspaceDirName(root))
	dirents, err := os.ReadDir(dir)
	if err != nil {
		writeErr(w, http.StatusNotFound, "SESSION_NOT_FOUND", "会话不存在。")
		return
	}
	var path string
	for _, d := range dirents {
		m := sessionFilePattern.FindStringSubmatch(d.Name())
		if m != nil && strings.EqualFold(m[2], id) {
			path = filepath.Join(dir, d.Name())
			break
		}
	}
	if path == "" {
		writeErr(w, http.StatusNotFound, "SESSION_NOT_FOUND", "会话不存在。")
		return
	}
	messages, owned := readSessionMessages(path, root)
	if !owned {
		writeErr(w, http.StatusNotFound, "SESSION_NOT_FOUND", "会话不存在。")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "sessionId": id, "messages": messages})
}

// readSessionMessages streams a session file line by line and projects its
// user/assistant messages (text parts only — thinking blocks and tool calls
// stay out of the transcript). Returns owned=false when the header cwd check
// fails, so a foreign session file is indistinguishable from a missing one.
func readSessionMessages(path, workspaceRoot string) ([]sessionMessage, bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 256*1024), 4*1024*1024)

	owned := false
	messages := make([]sessionMessage, 0, 64)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry struct {
			Type    string `json:"type"`
			Cwd     string `json:"cwd"`
			Message struct {
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &entry) != nil {
			// Tolerate a truncated tail (pod killed mid-write): keep what parsed.
			break
		}
		if !owned {
			if entry.Type != "session" || filepath.Clean(entry.Cwd) != workspaceRoot {
				return nil, false
			}
			owned = true
			continue
		}
		if entry.Type != "message" || (entry.Message.Role != "user" && entry.Message.Role != "assistant") {
			continue
		}
		var parts []string
		for _, part := range entry.Message.Content {
			if part.Type == "text" && strings.TrimSpace(part.Text) != "" {
				parts = append(parts, part.Text)
			}
		}
		if len(parts) > 0 {
			messages = append(messages, sessionMessage{Role: entry.Message.Role, Text: strings.Join(parts, "\n")})
		}
	}
	if !owned {
		return nil, false
	}
	if len(messages) > sessionMessagesCap {
		messages = messages[len(messages)-sessionMessagesCap:]
	}
	return messages, true
}

// escapedWorkspaceDirName mirrors Pi's session directory naming: the cwd with
// each path separator replaced by "-", wrapped in "--" ("/workspace" becomes
// "--workspace--"). The directory name alone is never trusted — see the cwd
// check in sessionFileSummary.
func escapedWorkspaceDirName(workspaceRoot string) string {
	return "--" + strings.ReplaceAll(strings.Trim(workspaceRoot, string(filepath.Separator)), string(filepath.Separator), "-") + "--"
}

// --- /v1/files --------------------------------------------------------------

type fileContent struct {
	Path     string `json:"path"`
	Encoding string `json:"encoding"` // "utf-8" | "base64"
	Contents string `json:"contents"`
}

// handleFiles batch-reads file contents. Query: ?paths=a/b,c/d. Each file must
// be regular, within MaxFileBytes, and pass the path-safety rules.
func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	raw := r.URL.Query().Get("paths")
	if raw == "" {
		writeErr(w, http.StatusBadRequest, "NO_PATHS", "缺少 paths 参数。")
		return
	}
	paths := strings.Split(raw, ",")
	if len(paths) > 200 {
		writeErr(w, http.StatusBadRequest, "TOO_MANY", "一次最多读取 200 个文件。")
		return
	}
	out := make([]fileContent, 0, len(paths))
	for _, rel := range paths {
		rel = strings.TrimSpace(rel)
		abs, err := s.resolveWorkspacePath(rel)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "BAD_PATH", "非法的文件路径。")
			return
		}
		info, err := os.Stat(abs)
		if err != nil || info.IsDir() || !info.Mode().IsRegular() {
			writeErr(w, http.StatusNotFound, "NOT_FOUND", "文件不存在。")
			return
		}
		if info.Size() > s.maxFileBytes() {
			writeErr(w, http.StatusRequestEntityTooLarge, "TOO_LARGE", "文件超过大小上限。")
			return
		}
		data, err := os.ReadFile(abs)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "READ_FAILED", "无法读取文件。")
			return
		}
		fc := fileContent{Path: filepath.ToSlash(filepath.Clean(rel))}
		if utf8.Valid(data) && !strings.ContainsRune(string(data), utf8.RuneError) {
			fc.Encoding, fc.Contents = "utf-8", string(data)
		} else {
			fc.Encoding, fc.Contents = "base64", base64.StdEncoding.EncodeToString(data)
		}
		out = append(out, fc)
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "files": out})
}

// --- /v1/file/write ---------------------------------------------------------

type writeRequest struct {
	Path     string `json:"path"`
	Encoding string `json:"encoding"` // "utf-8" | "base64"
	Contents string `json:"contents"`
}

// handleFileWrite performs a controlled single-file write (editor saves, chat
// attachments). The agent remains the primary writer; this exists for explicit
// user edits forwarded by the web IDE.
func (s *Server) handleFileWrite(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	var req writeRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, s.maxFileBytes()+1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "BAD_BODY", "请求体必须是有效的 JSON。")
		return
	}
	abs, err := s.resolveWorkspacePath(req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "BAD_PATH", "非法的文件路径。")
		return
	}
	var data []byte
	switch req.Encoding {
	case "utf-8":
		data = []byte(req.Contents)
	case "base64":
		d, derr := base64.StdEncoding.DecodeString(req.Contents)
		if derr != nil {
			writeErr(w, http.StatusBadRequest, "BAD_ENCODING", "base64 解码失败。")
			return
		}
		data = d
	default:
		writeErr(w, http.StatusBadRequest, "BAD_ENCODING", "encoding 必须是 utf-8 或 base64。")
		return
	}
	if int64(len(data)) > s.maxFileBytes() {
		writeErr(w, http.StatusRequestEntityTooLarge, "TOO_LARGE", "文件超过大小上限。")
		return
	}
	// Refuse to write through or onto a symlink (parent dirs are created fresh).
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法创建目录。")
		return
	}
	if fi, err := os.Lstat(abs); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		writeErr(w, http.StatusBadRequest, "BAD_PATH", "不允许覆盖符号链接。")
		return
	}
	if err := os.WriteFile(abs, data, 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法写入文件。")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "written": true, "size": len(data)})
}

// --- /v1/template -----------------------------------------------------------

// handleTemplate initialises the workspace from an uploaded tar.gz (the web
// IDE's scaffold). It refuses to run over a non-empty workspace to avoid
// clobbering existing files. Paths are sanitised against zip-slip.
func (s *Server) handleTemplate(w http.ResponseWriter, r *http.Request) {
	if !s.authFile(w, r) {
		return
	}
	root := filepath.Clean(s.cfg.WorkspaceDir)
	// Only scaffold into an empty (or ignorable-only) workspace.
	nonIgnorable := false
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return nil
		}
		if !isIgnoredName(d.Name()) {
			nonIgnorable = true
			return io.EOF
		}
		if d.IsDir() {
			return filepath.SkipDir
		}
		return nil
	})
	if nonIgnorable {
		writeErr(w, http.StatusConflict, "NOT_EMPTY", "工作区非空，拒绝重复初始化。")
		return
	}

	gz, err := gzip.NewReader(http.MaxBytesReader(w, r.Body, 256<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "BAD_ARCHIVE", "无法读取 gzip 压缩包。")
		return
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeErr(w, http.StatusBadRequest, "BAD_ARCHIVE", "tar 解压失败。")
			return
		}
		abs, perr := s.resolveWorkspacePath(hdr.Name)
		if perr != nil {
			// Skip entries that would violate path rules rather than aborting.
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(abs, 0o755); err != nil {
				writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法创建目录。")
				return
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法创建目录。")
				return
			}
			f, ferr := os.OpenFile(abs, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if ferr != nil {
				writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法写入文件。")
				return
			}
			_, cerr := io.Copy(f, tr)
			f.Close()
			if cerr != nil {
				writeErr(w, http.StatusInternalServerError, "WRITE_FAILED", "无法写入文件。")
				return
			}
		default:
			// Skip symlinks, devices, etc.
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiVersion": "v1", "initialized": true})
}

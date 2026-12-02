/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package bridge

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func fakePi(t *testing.T, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pi")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPiAgentFactoryAppendsConstitution(t *testing.T) {
	file, err := os.ReadFile("constitution.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, rule := range []string{
		"行为宪法", "中国法律法规", "色情、赌博、毒品", "压力测试", "10 次",
		"100 MiB", "不得泄露凭据", "StackBlitz WebContainer", "可以编写",
	} {
		if !strings.Contains(string(file), rule) {
			t.Errorf("constitution is missing %q", rule)
		}
	}

	pi := fakePi(t, `printf '%s\0' "$@"
printf '%s\0' "$(pwd -P)" "$HOME" "$PI_LITELLM_BASE_URL" "$PI_LITELLM_MODEL" "$PI_LITELLM_API_KEY_FILE" "$TEST_EXTRA" "$TEST_INHERITED" "$PATH"
`)
	workspace := t.TempDir()
	physicalWorkspace, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_INHERITED", "inherited value")
	cfg := PiAgentConfig{
		Binary:         pi,
		Model:          "model with spaces",
		LiteLLMBaseURL: "http://example.invalid/v1",
		APIKeyPath:     "/secrets/api-key",
		WorkspaceDir:   workspace,
		HomeDir:        "/test/home",
		Env:            []string{"HOME=/overridden", "TEST_EXTRA=extra value", "PATH=/custom/path"},
	}
	for _, tc := range []struct {
		name        string
		sessionArgs []string
	}{
		{name: "fresh session", sessionArgs: nil},
		{name: "continue", sessionArgs: []string{"--continue"}},
		{name: "resume by id", sessionArgs: []string{"--session", "01a21191-4429-7db7-9e60-755416e40aa6"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factory := PiAgentFactory(cfg)
			for spawn := 0; spawn < 2; spawn++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				agent, err := factory(ctx, tc.sessionArgs)
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				out, readErr := io.ReadAll(agent.Stdout())
				// The fake executable has already exited; reap it even if reading fails.
				_ = agent.Stop()
				cancel()
				if readErr != nil {
					t.Fatal(readErr)
				}
				got := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
				want := []string{"--mode", "rpc"}
				want = append(want, tc.sessionArgs...)
				want = append(want, "--provider", "litellm", "--model", cfg.Model, "--append-system-prompt", string(file))
				want = append(want, physicalWorkspace, cfg.HomeDir, cfg.LiteLLMBaseURL, cfg.Model, cfg.APIKeyPath, "extra value", "inherited value", "/custom/path")
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("spawn %d: arguments and environment = %q, want %q", spawn, got, want)
				}
			}
		})
	}
}

func TestPiAgentRPCRejectsMissingOrWrongToken(t *testing.T) {
	var started atomic.Int32
	srv := newTestServer(t, func(context.Context, []string) (Agent, error) {
		started.Add(1)
		return newFakeAgent(true), nil
	}, "secret", nil)
	hs := httptest.NewServer(http.HandlerFunc(srv.handleRPC))
	defer hs.Close()
	url := "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/rpc"
	for _, tc := range []struct {
		name       string
		header     http.Header
		wantStatus int
	}{
		{name: "missing", wantStatus: http.StatusUnauthorized},
		{name: "wrong", header: authHeader("wrong"), wantStatus: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, response, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: tc.header})
			if conn != nil {
				_ = conn.Close(websocket.StatusNormalClosure, "unexpected connection")
			}
			if err == nil || response == nil || response.StatusCode != tc.wantStatus {
				t.Fatalf("handshake response = %v, error = %v, want HTTP %d", response, err, tc.wantStatus)
			}
			if response.Body != nil {
				_ = response.Body.Close()
			}
		})
	}
	if started.Load() != 0 {
		t.Fatal("unauthenticated requests started a Pi process")
	}
}

func TestPiAgentRPCForwardsBash(t *testing.T) {
	pi := fakePi(t, `while IFS= read -r line; do printf '%s\n' "$line"; done
`)
	workspace := t.TempDir()
	factory := PiAgentFactory(PiAgentConfig{Binary: pi, WorkspaceDir: workspace, HomeDir: workspace})
	srv := newTestServer(t, factory, "secret", nil)
	hs := httptest.NewServer(http.HandlerFunc(srv.handleRPC))
	defer hs.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/rpc"
	conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: authHeader("secret")})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "done")

	// The fake Pi echoes the request; it does not execute the command.
	command := []byte(`{"id":"bash-1","type":"bash","command":"printf test"}`)
	if err := conn.Write(ctx, websocket.MessageText, command); err != nil {
		t.Fatal(err)
	}
	kind, got, err := conn.Read(ctx)
	if err != nil || kind != websocket.MessageText || !bytes.Equal(got, command) {
		t.Fatalf("bash request echo = %q, type = %v, error = %v", got, kind, err)
	}
}

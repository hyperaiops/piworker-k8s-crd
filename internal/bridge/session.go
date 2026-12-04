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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/coder/websocket"
)

// serveSession runs Pi RPC subprocess(es) for the lifetime of the WebSocket
// connection. Inbound frames are validated and written to the current agent's
// stdin; agent stdout JSONL records are forwarded unchanged as text frames.
// sessionArgs selects the Pi session to start (fresh / --continue / --session <id>).
//
// Resume resilience: a session file can be truncated when the previous pod was
// killed mid-write, and `pi --continue` exits immediately on a corrupt session
// (verified: exit 0, no frames, no error). Without a fallback the web IDE
// reconnects with --continue forever and the workspace never opens. So when a
// resume attempt dies before emitting a single frame, the agent is replaced
// once, in place, by a fresh-session agent on the SAME WebSocket — the client
// never sees the swap.
//
// The client->stdin read loop runs exactly once per connection (coder/websocket
// allows a single concurrent reader); the current agent is hot-swapped through
// a mutex-guarded holder.
func (s *Server) serveSession(connCtx context.Context, conn *websocket.Conn, sessionArgs []string) {
	ctx, cancel := context.WithCancel(connCtx)
	defer cancel()

	// The latest authenticated connection replaces a half-open predecessor.
	// Closing that socket ends its serveSession and terminates the old Pi child;
	// only the newest connection owns the session slot.
	s.sessionsMu.Lock()
	previous := s.active
	s.active = conn
	s.sessionsMu.Unlock()
	defer func() {
		s.sessionsMu.Lock()
		if s.active == conn {
			s.active = nil
		}
		s.sessionsMu.Unlock()
	}()
	if previous != nil {
		// A half-open peer never answers a close handshake. Force-close TCP
		// asynchronously so the old Pi child is reaped without blocking the
		// replacement. Its reader observes the same close and exits normally.
		go func() { _ = previous.CloseNow() }()
	}

	slot := &agentSlot{}
	agent, err := s.cfg.Agent(ctx, sessionArgs)
	if err != nil {
		s.log.Error("failed to start agent", "err", err)
		_ = conn.Close(websocket.StatusInternalError, "agent start failed")
		return
	}
	slot.set(agent)
	defer slot.stop()

	stdoutDone := make(chan struct{})
	frames := s.pumpStdout(ctx, conn, slot, agent, stdoutDone)

	// The single client->stdin reader for the whole connection.
	clientDone := make(chan struct{})
	go func() {
		s.forwardClientToAgent(ctx, conn, slot)
		close(clientDone)
	}()

	select {
	case <-clientDone:
		// Client disconnected; normal end.
	case <-stdoutDone:
		// The agent died on its own. A resume start that produced nothing is
		// almost certainly a corrupt session file — swap in a fresh agent.
		if len(sessionArgs) > 0 && *frames == 0 {
			s.log.Warn("resume start produced no frames; restarting with a fresh session")
			slot.stop()
			<-stdoutDone
			fresh, ferr := s.cfg.Agent(ctx, nil)
			if ferr != nil {
				s.log.Error("failed to start fallback agent", "err", ferr)
				break
			}
			slot.set(fresh)
			retryDone := make(chan struct{})
			s.pumpStdout(ctx, conn, slot, fresh, retryDone)
			select {
			case <-clientDone:
			case <-retryDone:
			}
		} else {
			<-clientDone
		}
	}

	cancel()
	_ = conn.Close(websocket.StatusNormalClosure, "session ended")
}

// agentSlot guards the currently running agent so the single stdin pump and
// the per-agent stdout/stderr pumps always agree on which process they serve.
type agentSlot struct {
	mu    sync.RWMutex
	agent Agent
}

func (s *agentSlot) set(a Agent) {
	s.mu.Lock()
	s.agent = a
	s.mu.Unlock()
}

func (s *agentSlot) current() Agent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.agent
}

func (s *agentSlot) stop() {
	s.mu.Lock()
	a := s.agent
	s.agent = nil
	s.mu.Unlock()
	if a != nil {
		_ = a.Stop()
	}
}

// pumpStdout forwards one agent's stdout to the client (one JSONL record per
// frame) and drains its stderr into the log. It closes done when the stdout
// stream ends. The frame count is reported through the returned pointer so the
// caller can tell a silent death (resume fallback) from a live session.
func (s *Server) pumpStdout(ctx context.Context, conn *websocket.Conn, slot *agentSlot, agent Agent, done chan struct{}) *int {
	frames := new(int)
	go func() {
		*frames = s.forwardAgentToClient(ctx, conn, agent)
		close(done)
	}()
	go s.drainAgentStderr(agent)
	return frames
}

// forwardClientToAgent reads one WebSocket text message at a time, validates it is a single
// JSON object with no embedded newlines, and writes it as one JSONL record to the current
// agent's stdin. It blocks until the connection closes or the context is canceled, and is
// the ONLY websocket reader for the connection.
func (s *Server) forwardClientToAgent(ctx context.Context, conn *websocket.Conn, slot *agentSlot) {
	for {
		msgType, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if msgType != websocket.MessageText {
			// Binary frames are protocol violations: a client must not be able to inject
			// arbitrary bytes that Pi would split on newlines.
			s.log.Warn("rejecting non-text websocket message")
			continue
		}
		if err := validateCommand(data); err != nil {
			s.log.Warn("rejecting inbound message", "err", err)
			continue
		}
		agent := slot.current()
		if agent == nil {
			s.log.Debug("dropping command; agent is being replaced")
			continue
		}
		if _, err := agent.Stdin().Write(append(data, '\n')); err != nil {
			// The agent died or is mid-swap; the client may keep sending, so
			// drop the frame rather than killing the reader loop.
			s.log.Debug("agent stdin write failed", "err", err)
			continue
		}
	}
}

// forwardAgentToClient reads JSONL records from the agent stdout and writes each, unchanged,
// as one WebSocket text message. It returns the number of frames forwarded when
// stdout reaches EOF or the context cancels.
func (s *Server) forwardAgentToClient(ctx context.Context, conn *websocket.Conn, agent Agent) int {
	frames := 0
	reader := bufio.NewReaderSize(agent.Stdout(), 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			// Pi guarantees one JSON record per line. Forward unmodified; drop the trailing
			// newline so the client receives the bare JSON object.
			record := line
			if record[len(record)-1] == '\n' {
				record = record[:len(record)-1]
			}
			if record[len(record)-1] == '\r' {
				record = record[:len(record)-1]
			}
			if err := conn.Write(ctx, websocket.MessageText, record); err != nil {
				return frames
			}
			frames++
		}
		if err != nil {
			return frames
		}
	}
}

// drainAgentStderr logs agent stderr line by line. Credentials are never placed in the agent
// command line or environment by the bridge, so no redaction is needed here; this is a
// defensive structured sink that keeps stderr out of the protocol stream.
func (s *Server) drainAgentStderr(agent Agent) {
	scanner := bufio.NewScanner(agent.Stderr())
	scanner.Buffer(make([]byte, 0, 64*1024), 256*1024)
	for scanner.Scan() {
		s.log.Warn("agent stderr", "line", scanner.Text())
	}
}

const maxCommandScan = 16 << 20

// validateCommand enforces the bridge's single-JSON-object framing rule for inbound
// commands without interpreting the Pi command schema. Newlines are rejected so a
// crafted frame can never split into multiple JSONL records on the agent's stdin.
func validateCommand(data []byte) error {
	if len(data) == 0 || len(data) > maxCommandScan {
		return errors.New("command length out of bounds")
	}
	for _, b := range data {
		if b == '\n' || b == '\r' {
			return errors.New("command must not contain newlines")
		}
	}
	var value map[string]json.RawMessage
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if len(value) == 0 {
		return errors.New("command must be a non-empty JSON object")
	}
	return nil
}

// Agent abstracts the Pi RPC subprocess so the session can be tested with a fake process.
type Agent interface {
	Stdin() io.Writer
	Stdout() io.Reader
	Stderr() io.Reader
	// Stop terminates the subprocess, first gracefully then forcibly after a bounded wait.
	Stop() error
}

// AgentFactory returns a running Agent bound to the given context. sessionArgs
// carries the validated Pi session flags for this connection (["--continue"],
// ["--session", "<id>"], or empty for a fresh session).
type AgentFactory func(ctx context.Context, sessionArgs []string) (Agent, error)

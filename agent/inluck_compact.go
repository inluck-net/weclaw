package agent

// inluck fork: idle compaction support for the claude CLI agent.
//
// Interactive Claude Code compacts a long conversation after about an hour of
// idleness ("idle compaction"), but not in `claude -p` mode, which is how
// WeClaw runs every message. Without it a WeChat session only compacts when it
// hits the auto-compact threshold, mid-question, and every turn before that
// carries the full history. The handler uses these two methods to compact a
// quiet session in the background instead.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

// Compactor is implemented by agents whose sessions can be compacted on demand.
type Compactor interface {
	// ContextTokens returns the size of the conversation's context as of its
	// last request (ok=false when unknown, e.g. no session yet).
	ContextTokens(conversationID string) (tokens int, ok bool)
	// Compact summarises the conversation's session in place (same session ID).
	Compact(ctx context.Context, conversationID string) (preTokens, postTokens int, err error)
}

var nonAlnum = regexp.MustCompile(`[^a-zA-Z0-9]`)

// claudeTranscriptPath returns where claude keeps the session's transcript:
// <config dir>/projects/<cwd with every non-alphanumeric char as '-'>/<id>.jsonl
func (a *CLIAgent) claudeTranscriptPath(sessionID string) string {
	dir := a.env["CLAUDE_CONFIG_DIR"]
	if dir == "" {
		dir = os.Getenv("CLAUDE_CONFIG_DIR")
	}
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		dir = filepath.Join(home, ".claude")
	}
	a.mu.Lock()
	cwd := a.cwd
	a.mu.Unlock()
	return filepath.Join(dir, "projects", nonAlnum.ReplaceAllString(cwd, "-"), sessionID+".jsonl")
}

// transcriptTailBytes: only the end of the transcript is read; the last
// request's usage (or a compaction marker) is always near the end.
const transcriptTailBytes = 4 << 20

// ContextTokens reads the session transcript and returns the context size of
// the last main-thread request, or the post-compaction size if a compaction
// came after it.
func (a *CLIAgent) ContextTokens(conversationID string) (int, bool) {
	if a.name == "codex" {
		return 0, false
	}
	a.mu.Lock()
	sid, ok := a.sessions[conversationID]
	a.mu.Unlock()
	if !ok || sid == "" {
		return 0, false
	}
	return transcriptContextTokens(a.claudeTranscriptPath(sid))
}

func transcriptContextTokens(path string) (int, bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.Size() > transcriptTailBytes {
		if _, err := f.Seek(st.Size()-transcriptTailBytes, io.SeekStart); err != nil {
			return 0, false
		}
	}
	var rec struct {
		Type        string `json:"type"`
		Subtype     string `json:"subtype"`
		IsSidechain bool   `json:"isSidechain"`
		Compact     *struct {
			PostTokens int `json:"postTokens"`
		} `json:"compactMetadata"`
		Message *struct {
			Usage *struct {
				Input       int `json:"input_tokens"`
				CacheRead   int `json:"cache_read_input_tokens"`
				CacheCreate int `json:"cache_creation_input_tokens"`
			} `json:"usage"`
		} `json:"message"`
	}
	tokens, found := 0, false
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1024*1024), maxStreamLineBytes)
	for sc.Scan() {
		line := sc.Bytes()
		// Cheap prefilter: only usage lines and compaction markers matter.
		s := string(line)
		if !strings.Contains(s, `"usage"`) && !strings.Contains(s, `compact_boundary`) {
			continue
		}
		rec.Type, rec.Subtype, rec.IsSidechain, rec.Compact, rec.Message = "", "", false, nil, nil
		if json.Unmarshal(line, &rec) != nil || rec.IsSidechain {
			continue
		}
		switch {
		case rec.Subtype == "compact_boundary" && rec.Compact != nil && rec.Compact.PostTokens > 0:
			tokens, found = rec.Compact.PostTokens, true
		case rec.Type == "assistant" && rec.Message != nil && rec.Message.Usage != nil:
			u := rec.Message.Usage
			if t := u.Input + u.CacheRead + u.CacheCreate; t > 0 {
				tokens, found = t, true
			}
		}
	}
	return tokens, found
}

// Compact runs `claude -p /compact --resume <session>`. Checked on claude
// 2.1.332: it keeps the session ID, emits a compact_boundary event with
// pre/post token counts, and the next --resume still knows the conversation.
func (a *CLIAgent) Compact(ctx context.Context, conversationID string) (int, int, error) {
	if a.name == "codex" {
		return 0, 0, fmt.Errorf("compact not supported for %s", a.name)
	}
	a.mu.Lock()
	sid, ok := a.sessions[conversationID]
	cwd := a.cwd
	a.mu.Unlock()
	if !ok || sid == "" {
		return 0, 0, fmt.Errorf("no session for %s", conversationID)
	}
	args := []string{"-p", "/compact", "--output-format", "stream-json", "--verbose"}
	if a.model != "" {
		args = append(args, "--model", a.model)
	}
	args = append(args, a.args...)
	args = append(args, "--resume", sid)

	cmd := exec.CommandContext(ctx, a.command, args...)
	if cwd != "" {
		cmd.Dir = cwd
	}
	if len(a.env) > 0 {
		env, err := mergeEnv(os.Environ(), a.env)
		if err != nil {
			return 0, 0, fmt.Errorf("build %s env: %w", a.name, err)
		}
		cmd.Env = env
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return 0, 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, 0, fmt.Errorf("start %s: %w", a.name, err)
	}
	log.Printf("[cli] compacting session (session=%s, conversation=%s, pid=%d)", sid, conversationID, cmd.Process.Pid)

	pre, post, boundary := 0, 0, false
	var resultErr string
	sc := bufio.NewScanner(out)
	sc.Buffer(make([]byte, 0, 1024*1024), maxStreamLineBytes)
	for sc.Scan() {
		var ev struct {
			Type    string `json:"type"`
			Subtype string `json:"subtype"`
			IsError bool   `json:"is_error"`
			Result  string `json:"result"`
			Meta    *struct {
				Pre  int `json:"pre_tokens"`
				Post int `json:"post_tokens"`
			} `json:"compact_metadata"`
		}
		if json.Unmarshal(sc.Bytes(), &ev) != nil {
			continue
		}
		if ev.Subtype == "compact_boundary" {
			boundary = true
			if ev.Meta != nil {
				pre, post = ev.Meta.Pre, ev.Meta.Post
			}
		}
		if ev.Type == "result" && ev.IsError {
			resultErr = ev.Result
		}
	}
	_, _ = io.Copy(io.Discard, out)
	werr := cmd.Wait()
	if !boundary {
		msg := strings.TrimSpace(resultErr)
		if msg == "" {
			msg = strings.TrimSpace(stderr.String())
		}
		if werr != nil {
			return 0, 0, fmt.Errorf("compact failed: %w: %s", werr, msg)
		}
		return 0, 0, fmt.Errorf("compact produced no compact_boundary: %s", msg)
	}
	return pre, post, nil
}

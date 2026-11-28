package agent

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestContextTokensFromTranscript(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	cwd := "/root/.openclaw/workspace"
	a := NewCLIAgent(CLIAgentConfig{Name: "claude", Command: "claude", Cwd: cwd})
	if _, ok := a.ContextTokens("u1"); ok {
		t.Fatal("tokens known without a session")
	}
	a.sessions["u1"] = "sid1"
	path := filepath.Join(home, ".claude", "projects", "-root--openclaw-workspace", "sid1.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	usage := func(in, read, create int, side bool) string {
		sc := "false"
		if side {
			sc = "true"
		}
		return `{"type":"assistant","isSidechain":` + sc + `,"message":{"usage":{"input_tokens":` + itoa(in) + `,"cache_read_input_tokens":` + itoa(read) + `,"cache_creation_input_tokens":` + itoa(create) + `}}}` + "\n"
	}
	body := usage(10, 1000, 0, false) + usage(5, 150000, 2000, false) + usage(1, 999999, 0, true) + `{"type":"user","message":{"content":"hi"}}` + "\n"
	os.WriteFile(path, []byte(body), 0o600)
	if got, ok := a.ContextTokens("u1"); !ok || got != 152005 {
		t.Fatalf("got %d %v, want 152005 (sidechain ignored)", got, ok)
	}
	body += `{"type":"system","subtype":"compact_boundary","compactMetadata":{"trigger":"manual","preTokens":152005,"postTokens":24000}}` + "\n"
	os.WriteFile(path, []byte(body), 0o600)
	if got, _ := a.ContextTokens("u1"); got != 24000 {
		t.Fatalf("after compaction got %d, want 24000", got)
	}
}

func itoa(n int) string { return strconv.Itoa(n) }

func TestCompactRunsSlashCompactOnSession(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	fake := filepath.Join(dir, "claude")
	script := "#!/bin/sh\necho \"$@\" > " + argsFile + "\n" +
		"echo '{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"session_id\":\"sid1\",\"compact_metadata\":{\"trigger\":\"manual\",\"pre_tokens\":200000,\"post_tokens\":30000}}'\n" +
		"echo '{\"type\":\"result\",\"subtype\":\"success\",\"session_id\":\"sid1\",\"result\":\"\",\"is_error\":false}'\n"
	os.WriteFile(fake, []byte(script), 0o755)
	a := NewCLIAgent(CLIAgentConfig{Name: "claude", Command: fake, Cwd: dir, Model: "MiniMax-M3", Args: []string{"--max-turns", "60"}})
	if _, _, err := a.Compact(context.Background(), "u1"); err == nil {
		t.Fatal("compact without a session should fail")
	}
	a.sessions["u1"] = "sid1"
	pre, post, err := a.Compact(context.Background(), "u1")
	if err != nil || pre != 200000 || post != 30000 {
		t.Fatalf("pre=%d post=%d err=%v", pre, post, err)
	}
	got, _ := os.ReadFile(argsFile)
	if !strings.Contains(string(got), "-p /compact") || !strings.Contains(string(got), "--resume sid1") {
		t.Fatalf("args = %q", got)
	}

	// No compact_boundary = failure, even with exit 0.
	os.WriteFile(fake, []byte("#!/bin/sh\necho '{\"type\":\"result\",\"is_error\":true,\"result\":\"nothing to compact\"}'\n"), 0o755)
	if _, _, err := a.Compact(context.Background(), "u1"); err == nil || !strings.Contains(err.Error(), "nothing to compact") {
		t.Fatalf("err = %v", err)
	}
}

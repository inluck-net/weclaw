package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A Read of an image puts its base64 into one stream-json line; a ~500 KB PNG
// produces a ~1.3 MB line (measured with claude 2.1.332). The reply comes after
// it and must not be lost.
func TestChatClaudeSurvivesOversizedStreamLine(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	big := filepath.Join(dir, "big.txt")
	if err := os.WriteFile(big, []byte(strings.Repeat("A", 2*1024*1024)), 0o644); err != nil {
		t.Fatal(err)
	}
	fake := filepath.Join(dir, "claude")
	script := "#!/bin/sh\n" +
		"echo '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"s1\"}'\n" +
		"printf '{\"type\":\"user\",\"session_id\":\"s1\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"content\":\"'\n" +
		"cat " + big + "\n" +
		"printf '\"}]}}\\n'\n" +
		"echo '{\"type\":\"assistant\",\"session_id\":\"s1\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"v3 is ready\"}]}}'\n" +
		"echo '{\"type\":\"result\",\"session_id\":\"s1\",\"result\":\"v3 is ready\",\"is_error\":false}'\n"
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	a := NewCLIAgent(CLIAgentConfig{Name: "claude", Command: fake, Cwd: dir})
	got, err := a.Chat(context.Background(), "conv1", "hi")
	if err != nil {
		t.Fatalf("Chat returned error: %v", err)
	}
	if got != "v3 is ready" {
		t.Fatalf("Chat = %q, want %q", got, "v3 is ready")
	}
}

// A run that answers, keeps working (e.g. a background task finishes), then
// answers again emits two "result" events. Both answers must reach the user.
func TestChatClaudeKeepsEarlierTurnResults(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	fake := filepath.Join(dir, "claude")
	script := "#!/bin/sh\n" +
		"echo '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"s1\"}'\n" +
		"echo '{\"type\":\"assistant\",\"session_id\":\"s1\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"first answer\"}]}}'\n" +
		"echo '{\"type\":\"result\",\"session_id\":\"s1\",\"result\":\"first answer\",\"is_error\":false}'\n" +
		"echo '{\"type\":\"system\",\"subtype\":\"task_notification\",\"session_id\":\"s1\"}'\n" +
		"echo '{\"type\":\"assistant\",\"session_id\":\"s1\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"background done\"}]}}'\n" +
		"echo '{\"type\":\"result\",\"session_id\":\"s1\",\"result\":\"background done\",\"is_error\":false}'\n"
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	a := NewCLIAgent(CLIAgentConfig{Name: "claude", Command: fake, Cwd: dir})

	// Without a callback both answers are joined.
	got, err := a.Chat(context.Background(), "conv1", "hi")
	if err != nil {
		t.Fatalf("Chat error: %v", err)
	}
	if got != "first answer\n\nbackground done" {
		t.Fatalf("Chat = %q", got)
	}

	// With a callback the first answer is handed out as soon as work resumes.
	var interim []string
	ctx := WithInterimReply(context.Background(), func(s string) { interim = append(interim, s) })
	got, err = a.Chat(ctx, "conv2", "hi")
	if err != nil {
		t.Fatalf("Chat error: %v", err)
	}
	if len(interim) != 1 || interim[0] != "first answer" || got != "background done" {
		t.Fatalf("interim=%q final=%q", interim, got)
	}
}

// Text written before another tool call is progress; the final text is not
// sent twice; short narration is skipped.
func TestChatClaudeSendsMidTurnProgress(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	fake := filepath.Join(dir, "claude")
	line := func(content string) string {
		return "echo '{\"type\":\"assistant\",\"session_id\":\"s1\",\"message\":{\"content\":[" + content + "]}}'\n"
	}
	script := "#!/bin/sh\n" +
		line(`{"type":"text","text":"让我看看"}`) +
		line(`{"type":"tool_use","name":"Bash"}`) +
		line(`{"type":"text","text":"数据看完了：10 组间歇配速都在 4:05 左右，但组间心率压不回 145。"}`) +
		line(`{"type":"tool_use","name":"Bash"}`) +
		line(`{"type":"text","text":"最终结论：间歇强度被稀释了，明天长距离前 3 km 要控速，整体仍按计划推进。"}`) +
		"echo '{\"type\":\"result\",\"session_id\":\"s1\",\"result\":\"最终结论：间歇强度被稀释了，明天长距离前 3 km 要控速，整体仍按计划推进。\",\"is_error\":false}'\n"
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	a := NewCLIAgent(CLIAgentConfig{Name: "claude", Command: fake, Cwd: dir})
	var progress []string
	ctx := WithProgressText(context.Background(), 20, func(s string) { progress = append(progress, s) })
	got, err := a.Chat(ctx, "conv1", "hi")
	if err != nil {
		t.Fatal(err)
	}
	if len(progress) != 1 || !strings.HasPrefix(progress[0], "数据看完了") {
		t.Fatalf("progress = %q", progress)
	}
	if !strings.HasPrefix(got, "最终结论") {
		t.Fatalf("final = %q", got)
	}
}

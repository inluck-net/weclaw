package messaging

// inluck fork: chat UX features kept in one file so upstream merges stay simple.
//   - per-chat queue: one agent run per user at a time; a message that arrives
//     while a run is going gets an immediate "queued" ack and runs afterwards.
//   - attachment fallback: when a native WeChat upload fails, run a configured
//     command that publishes the file and prints a URL, and send the link.
//   - idle reset: start a fresh agent session after a long quiet gap.
//   - /new warm-up: after a reset, run one greeting turn (as OpenClaw does).
//   - idle compaction: see inluck_compact.go.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fastclaw-ai/weclaw/ilink"
)

const chatBusyAck = "上一条还在处理中，这条已排队，处理完马上接着回。"

// UXOptions holds the fork's opt-in features. Zero values keep upstream behavior.
type UXOptions struct {
	AttachmentFallbackCommand string        // argv[0] path; called as <cmd> <file>, prints a URL
	IdleReset                 time.Duration // 0 = never
	NewSessionPrompt          string        // "" = no warm-up turn after /new
	ProgressTextMinChars      int           // 0 = off; else send mid-turn text of at least this many characters
	IdleCompactAfter          time.Duration // 0 = off; compact a quiet session after this long
	IdleCompactMinTokens      int           // only compact sessions at least this large
}

// SetUXOptions configures the fork features.
func (h *Handler) SetUXOptions(o UXOptions) {
	h.mu.Lock()
	h.ux = o
	h.mu.Unlock()
	if o.IdleReset > 0 || o.IdleCompactAfter > 0 {
		h.loadLastActivity()
	}
}

func (h *Handler) uxOptions() UXOptions {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.ux
}

// ---- per-chat queue ----

// acquireChat blocks until this user has no other agent run in flight. If it
// has to wait, it first tells the user the message is queued.
func (h *Handler) acquireChat(ctx context.Context, client *ilink.Client, msg ilink.WeixinMessage) (release func(), ok bool) {
	v, _ := h.chatGates.LoadOrStore(msg.FromUserID, make(chan struct{}, 1))
	gate := v.(chan struct{})
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, true
	default:
	}
	log.Printf("[handler] %s has a run in flight; queueing message", msg.FromUserID)
	if client != nil {
		if err := SendTextReply(ctx, client, msg.FromUserID, chatBusyAck, msg.ContextToken, NewClientID()); err != nil {
			log.Printf("[handler] failed to send queued ack to %s: %v", msg.FromUserID, err)
		}
	}
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, true
	case <-ctx.Done():
		return nil, false
	}
}

// ---- attachment fallback ----

// publishAttachmentFallback runs the configured command on path and returns the
// URL it printed (last non-empty line, must be http(s)).
func publishAttachmentFallback(ctx context.Context, command, path string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, command, path).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return "", fmt.Errorf("%s: %w: %s", command, err, strings.TrimSpace(string(ee.Stderr)))
		}
		return "", fmt.Errorf("%s: %w", command, err)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	url := strings.TrimSpace(lines[len(lines)-1])
	if !strings.HasPrefix(url, "https://") && !strings.HasPrefix(url, "http://") {
		return "", fmt.Errorf("%s printed no URL (got %q)", command, truncate(url, 80))
	}
	return url, nil
}

// rewriteLinkedAttachments replaces each path line that was published via the
// fallback with a readable link line.
func rewriteLinkedAttachments(reply string, linked map[string]string) string {
	if len(linked) == 0 {
		return reply
	}
	lines := strings.Split(reply, "\n")
	for i, line := range lines {
		if url, ok := linked[strings.TrimSpace(line)]; ok {
			lines[i] = fmt.Sprintf("（微信图片服务器上传失败，改发链接）%s：%s", filepath.Base(strings.TrimSpace(line)), url)
		}
	}
	return strings.Join(lines, "\n")
}

// ---- idle reset ----

func lastActivityPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".weclaw", "last_activity.json")
}

func (h *Handler) loadLastActivity() {
	h.activityMu.Lock()
	defer h.activityMu.Unlock()
	if h.lastActivity == nil {
		h.lastActivity = make(map[string]time.Time)
	}
	p := h.activityPath
	if p == "" {
		p = lastActivityPath()
		h.activityPath = p
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return
	}
	var m map[string]time.Time
	if json.Unmarshal(data, &m) == nil {
		for k, v := range m {
			h.lastActivity[k] = v
		}
	}
}

// touchActivity records a finished run. Must not hold activityMu.
func (h *Handler) touchActivity(key string, t time.Time) {
	h.activityMu.Lock()
	defer h.activityMu.Unlock()
	if h.lastActivity == nil {
		h.lastActivity = make(map[string]time.Time)
	}
	h.lastActivity[key] = t
	if h.activityPath == "" {
		return
	}
	data, err := json.Marshal(h.lastActivity)
	if err != nil {
		return
	}
	tmp := h.activityPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err == nil {
		_ = os.Rename(tmp, h.activityPath)
	}
}

// idleExpired reports whether key's last run is older than the idle limit.
// Unknown keys are not expired (no history = nothing to reset).
func (h *Handler) idleExpired(key string, now time.Time, limit time.Duration) (bool, time.Duration) {
	if limit <= 0 {
		return false, 0
	}
	h.activityMu.Lock()
	last, ok := h.lastActivity[key]
	h.activityMu.Unlock()
	if !ok {
		return false, 0
	}
	gap := now.Sub(last)
	return gap > limit, gap
}

func activityKey(agentName, userID string) string { return agentName + "|" + userID }

func humanGap(d time.Duration) string {
	if d >= 48*time.Hour {
		return fmt.Sprintf("%d 天", int(d.Hours()/24))
	}
	return fmt.Sprintf("%d 小时", int(d.Hours()))
}

// ---- interim replies ----

// interimSender returns a callback that sends a finished-but-not-final agent
// reply right away, and a counter of how many were sent.
func (h *Handler) interimSender(ctx context.Context, client *ilink.Client, msg ilink.WeixinMessage, agentName string) (func(string), func() int) {
	var mu sync.Mutex
	n := 0
	cb := func(text string) {
		text = strings.TrimSpace(text)
		if text == "" {
			return
		}
		mu.Lock()
		n++
		mu.Unlock()
		log.Printf("[handler] sending interim reply to %s (%d chars)", msg.FromUserID, len(text))
		h.sendReplyWithMedia(ctx, client, msg, agentName, text, NewClientID())
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return n
	}
	return cb, count
}

// errRepliedAlready marks a failed run whose earlier answer already reached the user.
var errRepliedAlready = errors.New("agent failed after an interim reply was sent")

// errorReply is the user-visible text for an agent error ("" = send nothing).
func errorReply(err error) string {
	if errors.Is(err, errRepliedAlready) {
		return ""
	}
	return fmt.Sprintf("Error: %v", err)
}

// newSessionGreeting runs the warm-up turn after /new when a prompt is
// configured. ok=false means fall back to the plain reset message.
func (h *Handler) newSessionGreeting(ctx context.Context, client *ilink.Client, msg ilink.WeixinMessage) (string, bool) {
	prompt := strings.TrimSpace(h.uxOptions().NewSessionPrompt)
	if prompt == "" {
		return "", false
	}
	ag := h.getDefaultAgent()
	if ag == nil {
		return "", false
	}
	var stopTyping func()
	if client != nil {
		stopTyping = StartTypingKeepalive(ctx, client, msg.FromUserID, msg.ContextToken)
		defer stopTyping()
	}
	reply, err := h.chatWithAgent(ctx, ag, client, msg, prompt)
	if err != nil || strings.TrimSpace(reply) == "" {
		log.Printf("[handler] /new warm-up failed for %s: %v", msg.FromUserID, err)
		return "", false
	}
	return reply, true
}

// progressSender sends mid-turn agent text (a finding written before the next
// tool call) so the user isn't left with only "typing…" for minutes.
func (h *Handler) progressSender(ctx context.Context, client *ilink.Client, msg ilink.WeixinMessage, agentName string) func(string) {
	var last time.Time
	return func(text string) {
		if !last.IsZero() && time.Since(last) < progressMinGap {
			log.Printf("[handler] progress text skipped (sent one %s ago)", time.Since(last).Round(time.Second))
			return
		}
		last = time.Now()
		log.Printf("[handler] sending progress text to %s (%d chars)", msg.FromUserID, len(text))
		h.sendReplyWithMedia(ctx, client, msg, agentName, text, NewClientID())
	}
}

// progressMinGap: at most one progress message per 45 s so a long turn can't
// flood the chat (judgment call).
var progressMinGap = 45 * time.Second

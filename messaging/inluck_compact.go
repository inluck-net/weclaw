package messaging

// inluck fork: idle compaction. Interactive Claude Code compacts a long
// conversation after about an hour of idleness; `claude -p` (how WeClaw runs
// every message) never does, so a WeChat session only compacts when it hits the
// auto-compact threshold, in the middle of a question (~50 s on MiniMax-M3).
// This loop compacts quiet sessions in the background instead.

import (
	"context"
	"log"
	"strings"
	"time"

	"github.com/fastclaw-ai/weclaw/agent"
)

// idleCompactInterval: how often quiet sessions are checked (judgment call:
// 5 min is small next to a 60 min idle threshold).
var idleCompactInterval = 5 * time.Minute

// idleCompactTimeout bounds one /compact run (measured ~10-50 s).
const idleCompactTimeout = 10 * time.Minute

// RunIdleCompactor checks for quiet sessions until ctx ends. No-op when the
// feature is off.
func (h *Handler) RunIdleCompactor(ctx context.Context) {
	if h.uxOptions().IdleCompactAfter <= 0 {
		return
	}
	log.Printf("[compact] idle compaction on: after %s, min %d tokens", h.uxOptions().IdleCompactAfter, h.uxOptions().IdleCompactMinTokens)
	t := time.NewTicker(idleCompactInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.idleCompactPass(ctx, time.Now())
		}
	}
}

// idleCompactPass compacts every session that has been quiet long enough, is
// big enough, and has not been handled since its last run.
func (h *Handler) idleCompactPass(ctx context.Context, now time.Time) {
	ux := h.uxOptions()
	if ux.IdleCompactAfter <= 0 {
		return
	}
	h.activityMu.Lock()
	snap := make(map[string]time.Time, len(h.lastActivity))
	for k, v := range h.lastActivity {
		if done, ok := h.compactedAt[k]; ok && done.Equal(v) {
			continue
		}
		snap[k] = v
	}
	h.activityMu.Unlock()

	for key, last := range snap {
		if ctx.Err() != nil {
			return
		}
		gap := now.Sub(last)
		if gap < ux.IdleCompactAfter {
			continue
		}
		if ux.IdleReset > 0 && gap > ux.IdleReset {
			continue // the next message starts a fresh session anyway
		}
		agentName, userID, ok := strings.Cut(key, "|")
		if !ok {
			continue
		}
		h.mu.RLock()
		ag := h.agents[agentName]
		h.mu.RUnlock()
		c, ok := ag.(agent.Compactor)
		if !ok {
			h.markCompacted(key, last)
			continue
		}
		tokens, known := c.ContextTokens(userID)
		if !known || tokens < ux.IdleCompactMinTokens {
			log.Printf("[compact] %s idle %s: skipped (tokens=%d known=%v, min %d)", key, gap.Round(time.Minute), tokens, known, ux.IdleCompactMinTokens)
			h.markCompacted(key, last)
			continue
		}

		// Take the chat's queue slot so a message can't run against the session
		// mid-compaction; if a run is in flight, try again next pass.
		v, _ := h.chatGates.LoadOrStore(userID, make(chan struct{}, 1))
		gate := v.(chan struct{})
		select {
		case gate <- struct{}{}:
		default:
			continue
		}
		h.activityMu.Lock()
		current := h.lastActivity[key]
		h.activityMu.Unlock()
		if !current.Equal(last) {
			<-gate // a message ran since the snapshot; not idle any more
			continue
		}
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, idleCompactTimeout)
		pre, post, err := c.Compact(cctx, userID)
		cancel()
		<-gate
		if err != nil {
			log.Printf("[compact] %s idle %s, %d tokens: compaction failed after %s: %v", key, gap.Round(time.Minute), tokens, time.Since(start).Round(time.Second), err)
		} else {
			log.Printf("[compact] %s idle %s: compacted %d -> %d tokens in %s", key, gap.Round(time.Minute), pre, post, time.Since(start).Round(time.Second))
		}
		// Mark failures too, so a broken session isn't retried every pass; the
		// next message makes it eligible again.
		h.markCompacted(key, last)
	}
}

func (h *Handler) markCompacted(key string, last time.Time) {
	h.activityMu.Lock()
	defer h.activityMu.Unlock()
	if h.compactedAt == nil {
		h.compactedAt = make(map[string]time.Time)
	}
	h.compactedAt[key] = last
}

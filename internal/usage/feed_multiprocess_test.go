package usage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/filelock"
	"github.com/yetone/magpie/internal/sessions"
)

func TestFeedChildHelper(t *testing.T) {
	role := os.Getenv("MAGPIE_FEED_TEST_ROLE")
	if role == "" {
		t.Skip("helper run by multi-process feed tests")
	}
	old := LogCalls
	LogCalls = func(time.Time) []sessions.Call { return nil }
	t.Cleanup(func() { LogCalls = old })
	if ts := os.Getenv("MAGPIE_FEED_TEST_CLOCK"); ts != "" {
		at, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			t.Fatal(err)
		}
		holdClock(t, at)
	}
	switch role {
	case "read":
		ResetFeedForTest()
		cursor := os.Getenv("MAGPIE_FEED_TEST_CURSOR")
		if cursor == "" {
			cursor = FeedStart
		}
		p, err := FeedRead(FeedRequest{Cursor: cursor, Limit: 100})
		if err != nil {
			fmt.Fprintf(os.Stderr, "child FeedRead error: %v\n", err)
			os.Exit(1)
		}
		if err := json.NewEncoder(os.Stdout).Encode(p); err != nil {
			t.Fatal(err)
		}
	case "hold_lock":
		lockPath := FeedPath() + ".lock"
		unlock, held := filelock.Lock(lockPath, time.Second)
		if !held {
			fmt.Fprintf(os.Stderr, "child failed to lock %s\n", lockPath)
			os.Exit(1)
		}
		defer unlock()
		fmt.Println("locked")
		// Wait until parent closes stdin.
		_, _ = bufio.NewReader(os.Stdin).ReadBytes('\n')
	default:
		t.Fatalf("unknown role %q", role)
	}
}

func runFeedChildRead(t *testing.T, home string, clock time.Time, cursor string) FeedPage {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestFeedChildHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"HOME="+home,
		"XDG_CONFIG_HOME="+filepath.Join(home, ".config"),
		"XDG_DATA_HOME="+filepath.Join(home, ".local", "share"),
		"XDG_CACHE_HOME="+filepath.Join(home, ".cache"),
		"MAGPIE_CONFIG_DIR=",
		"MAGPIE_FEED_TEST_ROLE=read",
		"MAGPIE_FEED_TEST_CLOCK="+clock.Format(time.RFC3339Nano),
		"MAGPIE_FEED_TEST_CURSOR="+cursor,
	)
	out, err := cmd.Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			t.Fatalf("child read failed: %v\nstderr: %s", err, ee.Stderr)
		}
		t.Fatalf("child read failed: %v", err)
	}
	var p FeedPage
	if err := json.NewDecoder(bytes.NewReader(out)).Decode(&p); err != nil {
		t.Fatalf("child JSON decode failed: %v\nout: %s", err, out)
	}
	return p
}

func TestFeedReloadsAcrossProcessesWithoutLosingRows(t *testing.T) {
	now := feedTest(t)
	home := os.Getenv("HOME")

	Append(Record{Time: now.Add(-3 * time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 1, Status: 200, Session: "s", RequestID: "r1"})
	p1 := feedRead(t, FeedStart, 100)
	if len(p1.Items) != 1 || p1.Items[0].Seq != 1 {
		t.Fatalf("p1 = %+v, want 1 item at seq 1", p1.Items)
	}
	r1ID := p1.Items[0].ID

	// Record R2 arrives and a second process reads the feed first.
	Append(Record{Time: now.Add(-2 * time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 2, Status: 200, Session: "s", RequestID: "r2"})
	child := runFeedChildRead(t, home, now, FeedStart)
	if len(child.Items) != 2 {
		t.Fatalf("child saw %d items, want 2: %+v", len(child.Items), child.Items)
	}
	var r2ID string
	var r2Seq int64
	for _, it := range child.Items {
		if it.ID != r1ID {
			r2ID, r2Seq = it.ID, it.Seq
		}
	}
	if r2ID == "" || r2Seq <= p1.Items[0].Seq {
		t.Fatalf("unexpected child items: %+v", child.Items)
	}

	// Record R3 arrives with a newer timestamp than R2 (ledger reads newest-first).
	// Parent has not reloaded R2 from disk yet; if it does not reload usage-feed.jsonl,
	// it assigns seq=2 to R3 and seq=3 to R2, so resuming from child.Next (seq=2)
	// silently drops R3 and redelivers R2 instead.
	Append(Record{Time: now.Add(-1 * time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 3, Status: 200, Session: "s", RequestID: "r3"})
	p2 := feedRead(t, child.Next, 100)
	if len(p2.Items) != 1 || p2.Items[0].Row.Input != 3 || p2.Items[0].Seq <= r2Seq {
		t.Fatalf("parent resuming from child cursor %q (after r2 at seq %d) got %+v, want only r3 (Input=3) at seq > %d", child.Next, r2Seq, p2.Items, r2Seq)
	}

	// Verify parent resuming from C1 (before child's update) sees both R2 and R3 in order.
	pFromC1 := feedRead(t, p1.Next, 100)
	if len(pFromC1.Items) != 2 {
		t.Fatalf("parent resuming from C1 saw %d items, want 2 (r2 and r3): %+v", len(pFromC1.Items), pFromC1.Items)
	}
	if pFromC1.Items[0].ID != r2ID || pFromC1.Items[0].Seq != r2Seq || pFromC1.Items[1].ID != p2.Items[0].ID || pFromC1.Items[1].Seq != p2.Items[0].Seq {
		t.Fatalf("parent resuming from C1 got %+v, want [r2@%d, r3@%d]", pFromC1.Items, r2Seq, p2.Items[0].Seq)
	}

	// Child writes R4 and passes its cursor back to parent; parent must accept it and see R4.
	Append(Record{Time: now, Agent: "codex", Provider: "p", Model: "m", Input: 4, Status: 200, Session: "s", RequestID: "r4"})
	child2 := runFeedChildRead(t, home, now, p2.Next)
	if len(child2.Items) != 1 || child2.Items[0].Row.Input != 4 {
		t.Fatalf("child2 = %+v, want single row with Input=4", child2.Items)
	}
	p3 := feedRead(t, child2.Next, 100)
	if len(p3.Items) != 0 || p3.Next != child2.Next {
		t.Fatalf("parent reading child2.Next = %+v, want empty caught-up page with cursor %q", p3, child2.Next)
	}

	// Verify journal file has a single epoch header and strictly valid JSONL lines.
	raw, err := os.ReadFile(FeedPath())
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) < 5 {
		t.Fatalf("journal has %d lines, want >= 5:\n%s", len(lines), raw)
	}
	var head feedLine
	if err := json.Unmarshal([]byte(lines[0]), &head); err != nil || head.Epoch == "" {
		t.Fatalf("bad journal header %q: %v", lines[0], err)
	}
	for i, line := range lines[1:] {
		var l feedLine
		if err := json.Unmarshal([]byte(line), &l); err != nil || l.ID == "" || l.Epoch != "" {
			t.Fatalf("bad journal line %d %q: %v", i+2, line, err)
		}
	}
}

func TestFeedLockSerializesAndFailsClosedWhenHeld(t *testing.T) {
	now := feedTest(t)
	home := os.Getenv("HOME")
	Append(Record{Time: now.Add(-time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 1, Status: 200, Session: "s", RequestID: "r1"})

	oldWait := feedLockWait
	feedLockWait = 120 * time.Millisecond
	t.Cleanup(func() { feedLockWait = oldWait })

	cmd := exec.Command(os.Args[0], "-test.run=^TestFeedChildHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"HOME="+home,
		"XDG_CONFIG_HOME="+filepath.Join(home, ".config"),
		"XDG_DATA_HOME="+filepath.Join(home, ".local", "share"),
		"XDG_CACHE_HOME="+filepath.Join(home, ".cache"),
		"MAGPIE_CONFIG_DIR=",
		"MAGPIE_FEED_TEST_ROLE=hold_lock",
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "locked\n" {
		t.Fatalf("child lock helper printed %q (err=%v)", line, err)
	}

	// Short context deadline returns context.DeadlineExceeded promptly.
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := FeedReadContext(ctx, FeedRequest{Cursor: FeedStart, Limit: 10}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("with short ctx got err=%v, want context.DeadlineExceeded", err)
	}

	// Background context fails closed with ErrQueryBusy once feedLockWait elapses.
	if _, err := FeedReadContext(context.Background(), FeedRequest{Cursor: FeedStart, Limit: 10}); !errors.Is(err, ErrQueryBusy) {
		t.Fatalf("while lock held got err=%v, want ErrQueryBusy", err)
	}

	// Release lock and verify read succeeds immediately.
	if _, err := stdin.Write([]byte("\n")); err != nil {
		t.Fatal(err)
	}
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("child lock helper exited %v", err)
	}
	p, err := FeedReadContext(context.Background(), FeedRequest{Cursor: FeedStart, Limit: 10})
	if err != nil || len(p.Items) != 1 {
		t.Fatalf("after lock released got items=%d err=%v, want 1 item and nil err", len(p.Items), err)
	}
}

func TestFeedReloadsWhenJournalDeletedByAnotherProcess(t *testing.T) {
	now := feedTest(t)
	Append(Record{Time: now.Add(-time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 1, Status: 200, Session: "s", RequestID: "r1"})
	p := feedRead(t, FeedStart, 100)

	// Remove journal without calling ResetFeedForTest().
	if err := os.Remove(FeedPath()); err != nil {
		t.Fatal(err)
	}
	feed.Lock()
	feed.memo = nil
	feed.Unlock()
	_, err := FeedRead(FeedRequest{Cursor: p.Next, Limit: 100})
	var fe *FeedError
	if !errors.As(err, &fe) || fe.Code != "cursor_reset" {
		t.Fatalf("deleted journal returned %v, want cursor_reset", err)
	}
}

func TestFeedPruneSkipsNoopRewriteAfterReload(t *testing.T) {
	now := feedTest(t)
	Append(Record{Time: now.Add(-time.Minute), Agent: "codex", Provider: "p", Model: "m", Input: 1, Status: 200, Session: "s", RequestID: "r1"})
	_ = feedRead(t, FeedStart, 100)
	before, err := statLogFile(FeedPath())
	if err != nil {
		t.Fatal(err)
	}

	// Simulate another process / reload reading the journal with no expired tombstones.
	ResetFeedForTest()
	_ = feedRead(t, FeedStart, 100)
	after, err := statLogFile(FeedPath())
	if err != nil {
		t.Fatal(err)
	}
	if !sameLogFile(before, after) {
		t.Fatalf("feedPrune rewrote usage-feed.jsonl even though nothing was pruned and journal was small")
	}
}

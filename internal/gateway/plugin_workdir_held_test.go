//go:build !windows

package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// A request whose folder is on a disk that never answers is sent all the
// same, with whether the folder is a git repository left unknown. Here the
// open that never returns is a FIFO's with no writer.
func TestRequestSentWhileItsFolderIsHeld(t *testing.T) {
	sent := make(chan http.Header, 8)
	pid := besideFake(t, "fakeco", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		sent <- r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"id":"c","object":"chat.completion.chunk","model":"fake-1","choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	repo := t.TempDir()
	for _, d := range []string{"objects", "refs"} {
		if err := os.MkdirAll(filepath.Join(repo, ".git", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(repo, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(repo, ".git", "commondir")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("no FIFO here: %v", err)
	}
	answer := sync.OnceFunc(func() {
		w, err := os.OpenFile(fifo, os.O_WRONLY, 0) // once the look has it open
		if err != nil {
			t.Error(err)
			return
		}
		os.Remove(fifo)
		w.Close()
	})
	t.Cleanup(answer)
	body, _ := json.Marshal(map[string]any{"model": pid + "/fake-1", "messages": []map[string]any{
		{"role": "system", "content": "You are pi.\n<cwd>\n" + repo + "\n</cwd>"},
		{"role": "user", "content": "hi"},
	}})

	late := time.AfterFunc(20*time.Second, answer)
	postProtoFrom(t, New(), "127.0.0.1:51000", "/v1/chat/completions", string(body))
	if !late.Stop() {
		t.Fatal("the request waited for the disk, 20s and on")
	}
	sawWorkPlace(t, "a held folder", <-sent, repo, "")
}

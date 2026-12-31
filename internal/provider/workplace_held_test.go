//go:build !windows

package provider

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// A disk can hold an open() for good: macOS does while it waits for the
// user to allow a removable volume, and so does a share that went away.
// Here that open is a FIFO's with no writer, at the .git's commondir. The
// folder is unknown for as long as it is held, asking again starts no
// second look, and the disk is looked at again once it answers.
func TestGitOnDiskHeldIsUnknown(t *testing.T) {
	held, fine := t.TempDir(), t.TempDir()
	for _, repo := range []string{held, fine} {
		for _, d := range []string{"objects", "refs"} {
			if err := os.MkdirAll(filepath.Join(repo, ".git", d), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(repo, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fifo := filepath.Join(held, ".git", "commondir")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("no FIFO here: %v", err)
	}
	answer := sync.OnceFunc(func() {
		w, err := os.OpenFile(fifo, os.O_WRONLY, 0) // once a look has it open
		if err != nil {
			t.Error(err)
			return
		}
		os.Remove(fifo)
		w.Close()
	})
	t.Cleanup(answer)

	late := time.AfterFunc(20*time.Second, answer)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { GitOnDisk(held) })
	}
	wg.Wait()
	for range 20 {
		if got := GitOnDisk(held); got != "" {
			t.Errorf("a folder whose disk hasn't answered: %q, want unknown", got)
			break
		}
	}
	if !late.Stop() {
		t.Fatal("still waiting for the disk after 20s")
	}
	stacks := make([]byte, 16<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	if n := strings.Count(string(stacks), "provider.GitAt("); n != 1 {
		t.Errorf("%d looks at the held folder are out after 28 asks, want 1", n)
	}
	if got := GitOnDisk(fine); got != "yes" {
		t.Errorf("another folder, while one is held: %q, want yes", got)
	}

	answer()
	for end := time.Now().Add(20 * time.Second); GitOnDisk(held) != "yes"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("still not looked at again 20s after the disk answered")
		}
	}
}

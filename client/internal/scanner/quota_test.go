package scanner

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/GhentiLabs/Trove/client/internal/chunkstore"
	"github.com/GhentiLabs/Trove/client/internal/gc"
	"github.com/GhentiLabs/Trove/client/internal/hasher"
	"github.com/GhentiLabs/Trove/client/internal/model"
	"github.com/GhentiLabs/Trove/client/internal/storage"
	"github.com/GhentiLabs/Trove/client/internal/watcher"
)

// version returns deterministic incompressible bytes for edit i, so each version has a
// real physical cost (compressible content would make history nearly free, and the
// physical quota would rightly never prune).
func version(i, n int) []byte {
	r := rand.New(rand.NewPCG(uint64(i)+1, 0x9e3779b9))
	b := make([]byte, n)
	for j := range b {
		b[j] = byte(r.Uint64())
	}
	return b
}

// TestScannerPrunesHistoryAtQuota checks the owner path prunes history oldest-first and
// reclaims its physical bytes so a repeatedly edited file stays within its quota, while
// the latest version is kept intact.
func TestScannerPrunesHistoryAtQuota(t *testing.T) {
	dir := t.TempDir()
	root := t.TempDir()
	ctx := context.Background()

	cdb, err := storage.Open(storage.Options{Path: filepath.Join(dir, "chunks.db"), MaxOpenConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cdb.Close() })
	const chunk = 300 << 10 // above the min chunk size
	// A small blob target lands each promoted history version in its own blob, as a real
	// folder's history spans many blobs — so forgetting old versions frees whole blobs
	// oldest-first. (Packed into one big blob, dead chunks can't be reclaimed until the
	// whole blob dies, which needs compaction; that granularity is a documented tradeoff.)
	cs, err := chunkstore.Open(chunkstore.Options{DB: cdb, BlobDir: filepath.Join(dir, "blobs"), BlobTargetSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	mdb, err := storage.Open(storage.Options{Path: filepath.Join(dir, "state.db"), MaxOpenConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mdb.Close() })
	ms, err := model.Open(model.Options{DB: mdb, NodeID: testNode, QuotaBytes: 3 * chunk})
	if err != nil {
		t.Fatal(err)
	}

	s, err := New(Options{Root: root, Chunks: cs, Model: ms, Watcher: watcher.NewFake(), KeepHistory: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const edits = 6
	for i := range edits {
		writeFileBytes(t, filepath.Join(root, "a.txt"), version(i, chunk))
		if err := s.reconcile(ctx); err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
	}

	used, err := gc.Chargeable(ctx, ms, cs)
	if err != nil {
		t.Fatalf("Chargeable: %v", err)
	}
	if used > 3*chunk {
		t.Fatalf("physical usage %d exceeds quota %d; history not pruned+swept", used, 3*chunk)
	}
	if got := content(t, cs, mustGet(t, ms, "a.txt").Manifest.Chunks); !equalBytes(got, version(edits-1, chunk)) {
		t.Fatal("current a.txt is not the latest edit")
	}
	// Oldest-first: the earliest edit's history chunk was pruned and swept, the latest survives.
	if chunkPresent(t, cs, version(0, chunk)) {
		t.Fatal("oldest history chunk not pruned; pruning is not oldest-first")
	}
	if !chunkPresent(t, cs, version(edits-1, chunk)) {
		t.Fatal("latest chunk was reclaimed")
	}
}

func writeFileBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}

func chunkPresent(t *testing.T, cs *chunkstore.Store, content []byte) bool {
	t.Helper()
	ok, err := cs.Has(context.Background(), hasher.Sum(content))
	if err != nil {
		t.Fatalf("Has: %v", err)
	}
	return ok
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

package chunkstore

import (
	"path/filepath"
	"testing"

	"github.com/GhentiLabs/Trove/client/internal/storage"
)

// TestCurrentDataFactor checks that the store probes its filesystem at open and reports
// the real on-disk cost of a current file: 1x when clones share extents (reflink), 2x
// when the clone is a physical copy. Quota admission relies on this to charge real disk.
func TestCurrentDataFactor(t *testing.T) {
	// A clone primitive that succeeds stands in for a reflink-capable filesystem; the root
	// shares the store's temp filesystem, so the same-filesystem precondition passes.
	reflink := func(src, dst string) error { return physicalCopy(src, dst) }
	if got := openFactorStore(t, reflink).CurrentDataFactor(); got != 1 {
		t.Fatalf("CurrentDataFactor with reflink = %d, want 1", got)
	}
	// A primitive that reports the clone unsupported forces the physical-copy fallback.
	noReflink := func(src, dst string) error { return errReflinkUnsupported }
	if got := openFactorStore(t, noReflink).CurrentDataFactor(); got != 2 {
		t.Fatalf("CurrentDataFactor without reflink = %d, want 2", got)
	}
}

// TestSameFilesystem checks the reflink precondition helper: two paths under one directory
// share a filesystem, and a missing path is an error (the caller treats that as no reflink).
func TestSameFilesystem(t *testing.T) {
	dir := t.TempDir()
	if same, err := sameFilesystem(dir, dir); err != nil || !same {
		t.Fatalf("sameFilesystem(dir, dir) = %v, %v; want true, nil", same, err)
	}
	if _, err := sameFilesystem(dir, filepath.Join(dir, "does-not-exist")); err == nil {
		t.Fatal("sameFilesystem on a missing path returned no error")
	}
}

func openFactorStore(t *testing.T, cloneFn func(src, dst string) error) *Store {
	t.Helper()
	dir := t.TempDir()
	db, err := storage.Open(storage.Options{Path: filepath.Join(dir, "idx.db"), MaxOpenConns: 4})
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s, err := Open(Options{DB: db, BlobDir: filepath.Join(dir, "blobs"), Root: dir, cloneFn: cloneFn})
	if err != nil {
		t.Fatalf("chunkstore.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

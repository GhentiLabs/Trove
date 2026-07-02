// Package holder implements the untrusted storage tier: a node that keeps a folder's
// data as opaque, key-blinded ciphertext blobs and serves them back without ever
// holding the folder key. It learns only blob sizes — never names, paths, or content.
package holder

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/GhentiLabs/Trove/client/internal/crypto"
)

// ErrNotFound is returned when no blob is stored under a blinded id.
var ErrNotFound = errors.New("holder: blob not found")

// ErrPledgeFull is returned when storing a blob would push the folder past the pledge
// this node lends it.
var ErrPledgeFull = errors.New("holder: pledge full")

// Store is a per-folder blind blob store: it maps a blinded id to opaque bytes on disk,
// one file per blob. It never sees plaintext or the folder key.
type Store struct {
	dir   string
	quota int64

	mu   sync.Mutex
	used int64
}

// Open creates the store directory if needed and returns a handle. quota caps the total
// stored ciphertext bytes; 0 is unlimited. Existing blobs are tallied on open, so the
// filesystem stays the source of truth and there is no counter to drift.
func Open(dir string, quota int64) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("holder: store dir: %w", err)
	}
	s := &Store{dir: dir, quota: quota}
	used, err := s.scanUsage()
	if err != nil {
		return nil, err
	}
	s.used = used
	return s, nil
}

// scanUsage sums the size of every stored blob.
func (s *Store) scanUsage() (int64, error) {
	var total int64
	err := filepath.WalkDir(s.dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || len(d.Name()) != 2*crypto.BlindIDLen {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("holder: tally usage: %w", err)
	}
	return total, nil
}

// Used is the total stored ciphertext bytes.
func (s *Store) Used() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used
}

// path shards blobs by the first byte of the blinded id so no single directory holds the
// whole folder's chunks.
func (s *Store) path(blinded [crypto.BlindIDLen]byte) (dir, file string) {
	name := hex.EncodeToString(blinded[:])
	return filepath.Join(s.dir, name[:2]), filepath.Join(s.dir, name[:2], name)
}

// Put stores data under the blinded id, replacing any existing blob atomically. It
// returns ErrPledgeFull when the store is capped and the write would exceed the cap.
// The payload is written to a temp file first (concurrent puts stage in parallel); the
// pledge check, rename, and tally update run under the store lock so a concurrent put or
// delete of the same content-addressed id cannot drift the tally.
func (s *Store) Put(blinded [crypto.BlindIDLen]byte, data []byte) error {
	shard, final := s.path(blinded)
	newSize := int64(len(data))

	if err := os.MkdirAll(shard, 0o700); err != nil {
		return fmt.Errorf("holder: shard dir: %w", err)
	}
	tmp, err := os.CreateTemp(shard, "put-*")
	if err != nil {
		return fmt.Errorf("holder: temp: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("holder: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("holder: sync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("holder: close: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var oldSize int64
	if info, err := os.Stat(final); err == nil {
		oldSize = info.Size()
	}
	if s.quota > 0 && s.used-oldSize+newSize > s.quota {
		return ErrPledgeFull
	}
	if err := os.Rename(tmpName, final); err != nil {
		return fmt.Errorf("holder: rename: %w", err)
	}
	s.used += newSize - oldSize
	return nil
}

// SetQuota changes the pledge cap live; 0 is unlimited. A holder over the new cap keeps
// what it holds and refuses further puts until it drops below the cap.
func (s *Store) SetQuota(quota int64) {
	s.mu.Lock()
	s.quota = quota
	s.mu.Unlock()
}

// Get returns the blob stored under the blinded id, or ErrNotFound.
func (s *Store) Get(blinded [crypto.BlindIDLen]byte) ([]byte, error) {
	_, file := s.path(blinded)
	data, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("holder: read: %w", err)
	}
	return data, nil
}

// Has reports whether a blob is stored under the blinded id.
func (s *Store) Has(blinded [crypto.BlindIDLen]byte) bool {
	_, file := s.path(blinded)
	_, err := os.Stat(file)
	return err == nil
}

// Delete removes the blob stored under the blinded id, if present, crediting its bytes
// back to the pledge. The stat, remove, and tally update run under the store lock so a
// concurrent put of the same id cannot drift the tally.
func (s *Store) Delete(blinded [crypto.BlindIDLen]byte) error {
	_, file := s.path(blinded)
	s.mu.Lock()
	defer s.mu.Unlock()
	var size int64
	if info, err := os.Stat(file); err == nil {
		size = info.Size()
	}
	if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("holder: delete: %w", err)
	}
	s.used -= size
	return nil
}

// BlobRef is a stored blob's blinded id and last-modified time, the input to a writer's
// garbage-collection sweep.
type BlobRef struct {
	ID        [crypto.BlindIDLen]byte
	ModMillis int64
}

// List returns up to limit stored blobs whose id sorts after the given id (the zero id
// starts from the beginning), in id order, for paginated enumeration during GC. WalkDir
// visits shards and files in lexical (= blinded-id) order, so the walk is bounded to the
// page: shards before the cursor are skipped and the walk stops once limit is reached.
func (s *Store) List(after [crypto.BlindIDLen]byte, limit int) ([]BlobRef, error) {
	afterHex := hex.EncodeToString(after[:])
	refs := make([]BlobRef, 0, limit)
	err := filepath.WalkDir(s.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != s.dir && d.Name() < afterHex[:2] {
				return filepath.SkipDir
			}
			return nil
		}
		if len(d.Name()) != 2*crypto.BlindIDLen || d.Name() <= afterHex {
			return nil
		}
		raw, err := hex.DecodeString(d.Name())
		if err != nil {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		var ref BlobRef
		copy(ref.ID[:], raw)
		ref.ModMillis = info.ModTime().UnixMilli()
		refs = append(refs, ref)
		if len(refs) >= limit {
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("holder: list: %w", err)
	}
	return refs, nil
}

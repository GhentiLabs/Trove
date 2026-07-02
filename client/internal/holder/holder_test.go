package holder

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"github.com/GhentiLabs/Trove/client/internal/crypto"
	"github.com/GhentiLabs/Trove/client/internal/hasher"
	"github.com/GhentiLabs/Trove/client/internal/manifest"
)

func TestStoreRoundTrip(t *testing.T) {
	s, err := Open(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var id [crypto.BlindIDLen]byte
	id[0] = 0x7
	data := []byte("opaque ciphertext")

	if s.Has(id) {
		t.Fatal("Has true before Put")
	}
	if _, err := s.Get(id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get before Put err = %v, want ErrNotFound", err)
	}
	if err := s.Put(id, data); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if !s.Has(id) {
		t.Fatal("Has false after Put")
	}
	got, err := s.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get = %q, want %q", got, data)
	}
	if err := s.Put(id, []byte("replacement")); err != nil {
		t.Fatalf("Put replace: %v", err)
	}
	if got, _ := s.Get(id); !bytes.Equal(got, []byte("replacement")) {
		t.Fatalf("Get after replace = %q", got)
	}

	if err := s.Delete(id); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if s.Has(id) {
		t.Fatal("Has true after Delete")
	}
	if err := s.Delete(id); err != nil {
		t.Fatalf("Delete of absent blob: %v", err)
	}
}

func TestCatalogRoundTrip(t *testing.T) {
	cid := hasher.Sum([]byte("chunk"))
	in := []manifest.Manifest{
		{Kind: manifest.KindRegular, Path: "z/last.txt", Mode: 0o644, Chunks: []manifest.ChunkRef{{ID: cid, Length: 5}}},
		{Kind: manifest.KindDir, Path: "a", Mode: 0o755},
		{Kind: manifest.KindSymlink, Path: "a/link", SymlinkTarget: "../z/last.txt"},
		{Kind: manifest.KindRegular, Path: "a/exec", Mode: 0o755, Chunks: []manifest.ChunkRef{
			{ID: hasher.Sum([]byte("c1")), Length: 10}, {ID: hasher.Sum([]byte("c2")), Length: 20},
		}},
	}
	enc := EncodeCatalog(in)

	out, err := DecodeCatalog(enc)
	if err != nil {
		t.Fatalf("DecodeCatalog: %v", err)
	}
	if len(out) != len(in) {
		t.Fatalf("decoded %d entries, want %d", len(out), len(in))
	}
	// Output is sorted by path; check the manifest ids match regardless of input order.
	want := map[string]manifest.ID{}
	for _, m := range in {
		want[m.Path] = m.ID()
	}
	for _, m := range out {
		if m.ID() != want[m.Path] {
			t.Fatalf("manifest %q id mismatch after round-trip", m.Path)
		}
	}
}

func TestEncodeCatalogDeterministic(t *testing.T) {
	a := []manifest.Manifest{{Kind: manifest.KindDir, Path: "a"}, {Kind: manifest.KindDir, Path: "b"}}
	b := []manifest.Manifest{{Kind: manifest.KindDir, Path: "b"}, {Kind: manifest.KindDir, Path: "a"}}
	if !bytes.Equal(EncodeCatalog(a), EncodeCatalog(b)) {
		t.Fatal("catalog encoding is order-dependent")
	}
}

func TestDecodeCatalogRejectsGarbage(t *testing.T) {
	if _, err := DecodeCatalog([]byte("not a catalog")); err == nil {
		t.Fatal("DecodeCatalog accepted garbage")
	}
	enc := EncodeCatalog([]manifest.Manifest{{Kind: manifest.KindDir, Path: "a"}})
	if _, err := DecodeCatalog(enc[:len(enc)-1]); err == nil {
		t.Fatal("DecodeCatalog accepted truncated input")
	}
	if _, err := DecodeCatalog(append(enc, 0xFF)); err == nil {
		t.Fatal("DecodeCatalog accepted trailing bytes")
	}
}

func TestStorePledgeEnforced(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 100)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	blob := func(b byte) [crypto.BlindIDLen]byte {
		var id [crypto.BlindIDLen]byte
		id[0] = b
		return id
	}
	sixty := make([]byte, 60)

	if err := s.Put(blob(1), sixty); err != nil {
		t.Fatalf("first put: %v", err)
	}
	if s.Used() != 60 {
		t.Fatalf("Used = %d, want 60", s.Used())
	}
	// A second 60-byte blob would total 120 > 100: refused, and the first still serves.
	if err := s.Put(blob(2), sixty); !errors.Is(err, ErrPledgeFull) {
		t.Fatalf("over-pledge put err = %v, want ErrPledgeFull", err)
	}
	if s.Has(blob(2)) {
		t.Fatal("refused blob was stored")
	}
	if !s.Has(blob(1)) || s.Used() != 60 {
		t.Fatalf("existing blob or tally disturbed by a refused put: has=%v used=%d", s.Has(blob(1)), s.Used())
	}
	// Re-putting the same blob is size-neutral and always allowed.
	if err := s.Put(blob(1), sixty); err != nil || s.Used() != 60 {
		t.Fatalf("re-put err=%v used=%d, want nil/60", err, s.Used())
	}
	// Deleting frees the pledge so the second blob now fits.
	if err := s.Delete(blob(1)); err != nil || s.Used() != 0 {
		t.Fatalf("delete err=%v used=%d, want nil/0", err, s.Used())
	}
	if err := s.Put(blob(2), sixty); err != nil {
		t.Fatalf("put after freeing space: %v", err)
	}
}

func TestStoreUsageSeededOnOpen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var id [crypto.BlindIDLen]byte
	id[0] = 0x9
	if err := s.Put(id, make([]byte, 40)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// A fresh handle over the same dir tallies existing blobs and enforces against them.
	s2, err := Open(dir, 50)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if s2.Used() != 40 {
		t.Fatalf("reopened Used = %d, want 40", s2.Used())
	}
	var id2 [crypto.BlindIDLen]byte
	id2[0] = 0xA
	if err := s2.Put(id2, make([]byte, 20)); !errors.Is(err, ErrPledgeFull) {
		t.Fatalf("put over reopened pledge err = %v, want ErrPledgeFull", err)
	}
}

func TestStoreConcurrentSameIDPutNoDrift(t *testing.T) {
	s, err := Open(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var id [crypto.BlindIDLen]byte
	id[0] = 0x5
	data := make([]byte, 4096)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Put(id, data)
		}()
	}
	wg.Wait()
	// One content-addressed blob is on disk; the tally must equal its size, not a
	// multiple of it, however the concurrent puts interleaved.
	if s.Used() != 4096 {
		t.Fatalf("Used = %d after concurrent same-id puts, want 4096", s.Used())
	}
}

func TestStoreConcurrentPutDeleteSameID(t *testing.T) {
	s, err := Open(t.TempDir(), 0)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var id [crypto.BlindIDLen]byte
	id[0] = 0x6
	data := make([]byte, 2048)

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(2)
		go func() { defer wg.Done(); _ = s.Put(id, data) }()
		go func() { defer wg.Done(); _ = s.Delete(id) }()
	}
	wg.Wait()
	// Whether the blob ends present or absent, the tally must match reality exactly.
	want := int64(0)
	if s.Has(id) {
		want = 2048
	}
	if s.Used() != want {
		t.Fatalf("Used = %d, want %d (matching on-disk presence)", s.Used(), want)
	}
}

func TestStoreSetQuotaLive(t *testing.T) {
	s, err := Open(t.TempDir(), 0) // unlimited
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var a, b [crypto.BlindIDLen]byte
	a[0], b[0] = 1, 2
	if err := s.Put(a, make([]byte, 60)); err != nil {
		t.Fatalf("put a: %v", err)
	}
	// Lower the pledge below current usage: existing data stays, new puts are refused.
	s.SetQuota(50)
	if err := s.Put(b, make([]byte, 10)); !errors.Is(err, ErrPledgeFull) {
		t.Fatalf("put over lowered pledge err = %v, want ErrPledgeFull", err)
	}
	if !s.Has(a) {
		t.Fatal("existing blob evicted by lowering the pledge")
	}
	// Raise it: the put now fits.
	s.SetQuota(1000)
	if err := s.Put(b, make([]byte, 10)); err != nil {
		t.Fatalf("put after raising pledge: %v", err)
	}
}

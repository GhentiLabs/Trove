package syncengine

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/GhentiLabs/Trove/client/internal/manifest"
)

// TestPledgeDeleteOfOtherFileEscapesPastPendingAdd is the wedge: a maxed replica must still
// apply a deletion of a *different* file that trails a still-pending over-pledge addition in
// the owner's log. The delete frees space and lands even though the add does not; the add is
// then admitted once the pledge is raised. This is the case the whole-file delete test in
// TestPledgeRefusesGrowthThenDeleteEscapes cannot exercise, since deleting the blocking file
// itself makes the delta pull-free.
func TestPledgeDeleteOfOtherFileEscapesPastPendingAdd(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)

	writeFile(t, owner.root, "small.bin", pseudoRandom(200<<10, 1))
	writeFile(t, owner.root, "mid.bin", pseudoRandom(300<<10, 2))
	owner.scan(t)
	// Room for small+mid, not for a 4 MiB addition, and big.bin alone still overruns the
	// pledge after mid is gone — so the delete of mid cannot un-max the folder by itself.
	replica.model.SetQuota(1 << 20)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, replicaEng := startSync(t, ctx, owner, replica)
	waitConverged(t, owner, replica)

	// A large addition cannot fit; the replica refuses it and reports maxed, holding mid.
	writeFile(t, owner.root, "big.bin", pseudoRandom(4<<20, 3))
	owner.scan(t)
	waitFor(t, convergeTimeout, "replica to report maxed", func() bool {
		maxed, short := replicaEng.folders[folderID].cfg.Health.Maxed()
		return maxed && short > 0
	})
	if _, err := os.Lstat(filepath.Join(replica.root, "big.bin")); !os.IsNotExist(err) {
		t.Fatalf("over-pledge file materialized: err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(replica.root, "mid.bin")); err != nil {
		t.Fatalf("mid.bin should still be held: %v", err)
	}

	// Delete mid.bin — a different path than the pending add, sitting behind it in the log.
	// The tombstone must reach the maxed replica and free mid's space; the replica stays
	// maxed because big.bin still overruns the pledge.
	if err := os.Remove(filepath.Join(owner.root, "mid.bin")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	owner.scan(t)
	waitFor(t, convergeTimeout, "delete to escape to the maxed replica", func() bool {
		_, err := os.Lstat(filepath.Join(replica.root, "mid.bin"))
		return os.IsNotExist(err)
	})
	if maxed, _ := replicaEng.folders[folderID].cfg.Health.Maxed(); !maxed {
		t.Fatal("replica should still be maxed while big.bin overruns the pledge")
	}
	if _, err := os.Lstat(filepath.Join(replica.root, "big.bin")); !os.IsNotExist(err) {
		t.Fatal("big.bin materialized while still over pledge")
	}

	// Raising the pledge lets the held addition land, converging the replica and clearing
	// the maxed mark — verifying the pin never dropped the skipped add.
	replica.model.SetQuota(16 << 20)
	waitConverged(t, owner, replica)
	if maxed, _ := replicaEng.folders[folderID].cfg.Health.Maxed(); maxed {
		t.Fatal("maxed not cleared after the pledge was raised")
	}
	assertTreesEqual(t, owner.root, replica.root)
}

// TestPledgeNetShrinkAlwaysAdmitted checks that a rewrite which lowers a file's size is
// admitted on a tight pledge even though it pulls all-new chunks: admission charges the
// projected working-set size, not the transient old+new sum, so a net-shrink never wedges.
func TestPledgeNetShrinkAlwaysAdmitted(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)

	writeFile(t, owner.root, "a.bin", pseudoRandom(4<<20, 1))
	owner.scan(t)
	replica.model.SetQuota(5 << 20) // holds the 4 MiB file, but not 4 MiB + 3 MiB at once

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, replicaEng := startSync(t, ctx, owner, replica)
	waitConverged(t, owner, replica)

	// Rewrite a.bin to a smaller, entirely different payload: every new chunk must be
	// pulled (need = 3 MiB), and the old 4 MiB is still on disk until the rename. Charging
	// old+new would refuse it; charging the 3 MiB end-state admits it.
	writeFile(t, owner.root, "a.bin", pseudoRandom(3<<20, 2))
	owner.scan(t)
	waitConverged(t, owner, replica)
	if maxed, _ := replicaEng.folders[folderID].cfg.Health.Maxed(); maxed {
		t.Fatal("net-shrink rewrite was refused; admission is not supersede-aware")
	}
	assertTreesEqual(t, owner.root, replica.root)
}

// TestPledgeRejectsUnderDeclaredChunkLength checks that a manifest which under-states a
// chunk's length cannot slip the real, larger chunk past the pledge: admission charges the
// declared length, so the fetch must reject a chunk whose served size differs.
func TestPledgeRejectsUnderDeclaredChunkLength(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)
	writeFile(t, owner.root, "seed.bin", pseudoRandom(400<<10, 1))
	owner.scan(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, replicaEng := startSync(t, ctx, owner, replica)
	waitConverged(t, owner, replica)
	coord := replicaEng.folders[folderID].cfg.Coord

	// A chunk the owner holds but the replica lacks, referenced by no synced manifest.
	data := pseudoRandom(300<<10, 99)
	id, err := owner.chunks.Put(ctx, owner.fc, data)
	if err != nil {
		t.Fatalf("owner put: %v", err)
	}

	// Pulling it under a declared length shorter than reality must be rejected, storing
	// nothing — otherwise a lying manifest under-charges the pledge for oversized content.
	if err := coord.pull(ctx, []manifest.ChunkRef{{ID: id, Length: int64(len(data)) - 1}}, ownerID); err == nil {
		t.Fatal("pull accepted a chunk whose served size exceeds its declared length")
	}
	if has, _ := replica.chunks.Has(ctx, id); has {
		t.Fatal("under-declared chunk was stored despite the length mismatch")
	}

	// The same chunk with its true length pulls and stores cleanly.
	if err := coord.pull(ctx, []manifest.ChunkRef{{ID: id, Length: int64(len(data))}}, ownerID); err != nil {
		t.Fatalf("honest-length pull failed: %v", err)
	}
	if has, _ := replica.chunks.Has(ctx, id); !has {
		t.Fatal("honest-length chunk was not stored")
	}
}

// TestPledgeCarryTooBigStillPropagatesDelete checks the single-file-too-big carry path: a
// file larger than the pledge whose chunk list spans many delta pages is refused without
// pulling any of its chunks (no orphans), and a deletion trailing it in the log still
// reaches the maxed replica.
func TestPledgeCarryTooBigStillPropagatesDelete(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)

	writeFile(t, owner.root, "mid.bin", pseudoRandom(100<<10, 1))
	owner.scan(t)
	replica.model.SetQuota(600 << 10) // holds mid, not a 2 MiB file

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ownerSess, replicaSess := memSessionPair(t, ctx, owner, replica)
	// A tiny delta budget forces the big file's chunk list across many continuation pages.
	ownerEng, err := New(Options{
		Session: ownerSess, MaxDeltaBytes: 300,
		Folders: []FolderConfig{{FolderID: folderID, Role: RoleWriter, Root: owner.root, FolderCtx: owner.fc, Model: owner.model, Chunks: owner.chunks, Coord: NewCoordinator(folderID, owner.fc, owner.chunks, 0, nil)}},
	})
	if err != nil {
		t.Fatalf("owner engine: %v", err)
	}
	health := &FolderHealth{}
	coord := NewCoordinator(folderID, replica.fc, replica.chunks, 0, nil)
	replicaEng, err := New(Options{
		Session: replicaSess, MaxDeltaBytes: 300,
		Folders: []FolderConfig{{FolderID: folderID, Role: RoleReader, Root: replica.root, FolderCtx: replica.fc, Model: replica.model, Chunks: replica.chunks, Coord: coord, Health: health}},
	})
	if err != nil {
		t.Fatalf("replica engine: %v", err)
	}
	ownerSess.SetControlHandler(ownerEng.Handle)
	replicaSess.SetControlHandler(replicaEng.Handle)
	go func() { _ = ownerSess.Run(ctx) }()
	go func() { _ = replicaSess.Run(ctx) }()
	go func() { _ = ownerEng.Drive(ctx) }()
	go func() { _ = replicaEng.Drive(ctx) }()

	waitConverged(t, owner, replica)
	storedBefore, err := replica.chunks.StoredBytes(ctx)
	if err != nil {
		t.Fatalf("StoredBytes: %v", err)
	}

	// A file far larger than the pledge, spanning many carry pages, is refused whole.
	writeFile(t, owner.root, "huge.bin", pseudoRandom(2<<20, 2))
	owner.scan(t)
	waitFor(t, convergeTimeout, "replica to report maxed on the carry file", func() bool {
		maxed, _ := health.Maxed()
		return maxed
	})
	if _, err := os.Lstat(filepath.Join(replica.root, "huge.bin")); !os.IsNotExist(err) {
		t.Fatalf("over-pledge carry file materialized: err=%v", err)
	}
	// The refused carry file must not have written any of its chunks: the pull was deferred
	// to completion and never issued.
	storedAfter, err := replica.chunks.StoredBytes(ctx)
	if err != nil {
		t.Fatalf("StoredBytes: %v", err)
	}
	if grew := storedAfter - storedBefore; grew > 64<<10 {
		t.Fatalf("refused carry file left %d orphan bytes in the chunk store", grew)
	}

	// A deletion trailing the huge carry in the log still reaches the maxed replica: the
	// carry pages are drained (refs read, nothing pulled) so the read cursor reaches the
	// tombstone.
	if err := os.Remove(filepath.Join(owner.root, "mid.bin")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	owner.scan(t)
	waitFor(t, convergeTimeout, "delete to escape past the carry file", func() bool {
		_, err := os.Lstat(filepath.Join(replica.root, "mid.bin"))
		return os.IsNotExist(err)
	})
	if maxed, _ := health.Maxed(); !maxed {
		t.Fatal("replica should still be maxed while the carry file overruns the pledge")
	}
}

// TestPledgeRefusesGrowthThenDeleteEscapes checks a replica whose pledge cannot hold a
// new large file refuses it (holding its last-good state and reporting maxed), and that a
// later deletion from the owner always goes through and clears the maxed state.
func TestPledgeRefusesGrowthThenDeleteEscapes(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)

	writeFile(t, owner.root, "small.bin", pseudoRandom(200<<10, 1))
	owner.scan(t)
	replica.model.SetQuota(1 << 20) // room for small.bin, not for a 4 MiB addition

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, replicaEng := startSync(t, ctx, owner, replica)
	waitConverged(t, owner, replica)
	smallRoot := owner.currentRoot(t)

	// A large addition cannot fit the pledge: the replica refuses it and reports maxed.
	writeFile(t, owner.root, "big.bin", pseudoRandom(4<<20, 2))
	owner.scan(t)
	waitFor(t, convergeTimeout, "replica to report maxed", func() bool {
		maxed, short := replicaEng.folders[folderID].cfg.Health.Maxed()
		return maxed && short > 0
	})
	if replica.currentRoot(t) != smallRoot {
		t.Fatal("replica advanced past its last-good state while maxed")
	}
	if _, err := os.Lstat(filepath.Join(replica.root, "big.bin")); !os.IsNotExist(err) {
		t.Fatalf("over-pledge file materialized: err=%v", err)
	}

	// Deleting the big file is a shrink: it must always be admitted, converging the
	// replica and clearing the maxed state.
	if err := os.Remove(filepath.Join(owner.root, "big.bin")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	owner.scan(t)
	waitConverged(t, owner, replica)
	if maxed, _ := replicaEng.folders[folderID].cfg.Health.Maxed(); maxed {
		t.Fatal("maxed not cleared after the folder shrank back within the pledge")
	}
}

// TestPledgeRaiseUnmaxes checks that raising the pledge lets a maxed replica take the
// sync it previously refused.
func TestPledgeRaiseUnmaxes(t *testing.T) {
	t.Parallel()
	owner := newPeer(t, ownerID)
	replica := newPeer(t, replicaID)

	writeFile(t, owner.root, "big.bin", pseudoRandom(4<<20, 3))
	owner.scan(t)
	replica.model.SetQuota(1 << 20) // too small for the 4 MiB file

	ctx1, cancel1 := context.WithCancel(context.Background())
	_, replicaEng := startSync(t, ctx1, owner, replica)
	waitFor(t, convergeTimeout, "replica to report maxed", func() bool {
		maxed, _ := replicaEng.folders[folderID].cfg.Health.Maxed()
		return maxed
	})
	cancel1()

	// Raise the pledge and reconnect: anti-entropy re-checks and now admits the file.
	replica.model.SetQuota(16 << 20)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	_, replicaEng2 := startSync(t, ctx2, owner, replica)
	waitConverged(t, owner, replica)
	if maxed, _ := replicaEng2.folders[folderID].cfg.Health.Maxed(); maxed {
		t.Fatal("still maxed after raising the pledge")
	}
	assertTreesEqual(t, owner.root, replica.root)
}

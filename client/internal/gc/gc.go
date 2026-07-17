// Package gc reclaims chunks no longer reachable from the current folder state or
// any retained snapshot. Reclamation is mark-and-sweep: the model is the sole
// authority on reachability, and a per-chunk grace age
// over last_seen_ms protects chunks a concurrent ingest is in the middle of
// referencing — so the sweep needs no lock spanning the separate chunk and
// sync-state databases. Forgetting a snapshot is a separate, cheap model
// operation; sweeping is the expensive, infrequent reclaim.
package gc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/GhentiLabs/Trove/client/internal/chunkstore"
	"github.com/GhentiLabs/Trove/client/internal/hasher"
	"github.com/GhentiLabs/Trove/client/internal/model"
)

// DefaultGraceAge is how long an unreferenced chunk is kept before a sweep may
// delete it. It must exceed the longest plausible mark-to-sweep gap so a chunk
// being referenced by an in-flight ingest is never collected.
const DefaultGraceAge = time.Hour

// Result reports what a sweep reclaimed.
type Result struct {
	ChunksDeleted    int
	BlobsReclaimed   int
	ObjectsReclaimed int
}

// Chargeable is a folder's physical storage against its quota: the working files
// it materializes (model) plus the chunks it stores on disk (chunkstore blobs and
// physical-copy clones). Reflink clones share extents with the working files and
// are not double-counted. SQLite databases are excluded.
func Chargeable(ctx context.Context, m *model.Store, cs *chunkstore.Store) (int64, error) {
	working, err := m.WorkingBytes(ctx)
	if err != nil {
		return 0, err
	}
	stored, err := cs.StoredBytes(ctx)
	if err != nil {
		return 0, err
	}
	return working + stored, nil
}

// FitToQuota prunes history until the folder fits its quota, returning the resulting
// size. An unlimited quota (<= 0) measures but never prunes.
func FitToQuota(ctx context.Context, m *model.Store, cs *chunkstore.Store, now time.Time) (int64, error) {
	if q := m.Quota(); q > 0 {
		return FitToTarget(ctx, m, cs, q, now)
	}
	return Chargeable(ctx, m, cs)
}

// FitToTarget frees dead storage, then forgets retained snapshots oldest-first until the
// folder's real on-disk size fits target bytes, returning the resulting size. It never
// evicts current files, and never forgets history when the current files alone already
// exceed target — so a change that cannot fit does not destroy retained history. Returns
// ErrQuotaExceeded when the current data still exceeds target with no history left to drop.
//
// Reclamation is precise and concurrency-safe without a grace window: ReclaimBlobs and
// ReclaimObjects free only backings no chunk row references (an in-flight chunk always has
// a row), and after each forget only the chunks that just became unreachable are deleted,
// gated by last_seen < now so a chunk a concurrent session re-referenced after this call
// began is skipped. In-flight chunks belong to no forgotten snapshot, so they are never
// victims.
func FitToTarget(ctx context.Context, m *model.Store, cs *chunkstore.Store, target int64, now time.Time) (int64, error) {
	// Free fully-dead backings first: this makes used reflect reclaimable disk rather than
	// dead-blob overhang (e.g. blobs left behind when a pull's chunks are cloned), so a
	// folder that actually fits is not spuriously refused.
	if _, err := cs.ReclaimBlobs(ctx); err != nil {
		return 0, err
	}
	if _, err := cs.ReclaimObjects(ctx); err != nil {
		return 0, err
	}
	used, err := Chargeable(ctx, m, cs)
	if err != nil {
		return 0, err
	}
	if used <= target {
		return used, nil
	}
	// Do not destroy history for a change that cannot fit: if the current files alone
	// already exceed target, refuse without forgetting anything. Current files cost
	// CurrentDataFactor times their logical size on disk (2 without reflink), and that
	// floor is what survives forgetting every snapshot.
	working, err := m.WorkingBytes(ctx)
	if err != nil {
		return used, err
	}
	if cs.CurrentDataFactor()*working > target {
		return used, model.ErrQuotaExceeded
	}

	cutoff := now.UnixMilli()
	snaps, err := m.ListSnapshots(ctx)
	if err != nil {
		return used, err
	}
	reachable, err := m.ReachableChunkIDs(ctx)
	if err != nil {
		return used, err
	}
	for _, snap := range snaps {
		// Forget is root-keyed, so a recurring root or a concurrent prune may already be gone.
		if err := m.Forget(ctx, snap.Root); err != nil && !errors.Is(err, model.ErrSnapshotNotFound) {
			return used, err
		}
		next, err := m.ReachableChunkIDs(ctx)
		if err != nil {
			return used, err
		}
		if victims := setMinus(reachable, next); len(victims) > 0 {
			if _, err := cs.DeleteChunks(ctx, victims, cutoff); err != nil {
				return used, err
			}
			if _, err := cs.ReclaimBlobs(ctx); err != nil {
				return used, err
			}
			if _, err := cs.ReclaimObjects(ctx); err != nil {
				return used, err
			}
		}
		reachable = next
		if used, err = Chargeable(ctx, m, cs); err != nil {
			return used, err
		}
		if used <= target {
			return used, nil
		}
	}
	return used, model.ErrQuotaExceeded
}

// setMinus returns the ids in a that are not in b.
func setMinus(a, b map[hasher.ChunkID]struct{}) []hasher.ChunkID {
	out := make([]hasher.ChunkID, 0, len(a))
	for id := range a {
		if _, ok := b[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

// Sweep deletes every chunk that is unreachable from the model and was last seen
// before now minus graceAge, then reclaims any blob or clone object no longer
// backing a chunk. now is the mark point: the cutoff is now-graceAge, so any
// chunk touched (Put, even a dedup) after the mark survives. Sweeping is
// crash-safe — it only ever deletes provably-unreachable, past-grace chunks, in
// independent transactions, so an interrupted sweep just leaves slack for the next run.
func Sweep(ctx context.Context, m *model.Store, cs *chunkstore.Store, graceAge time.Duration, now time.Time) (Result, error) {
	reachable, err := m.ReachableChunkIDs(ctx)
	if err != nil {
		return Result{}, err
	}
	cutoff := now.Add(-graceAge).UnixMilli()

	victims := make([]hasher.ChunkID, 0, 64)
	for stat, err := range cs.IterChunks(ctx) {
		if err != nil {
			return Result{}, err
		}
		if _, live := reachable[stat.ID]; live {
			continue
		}
		if stat.LastSeen >= cutoff {
			continue // within grace: a recent or in-flight reference
		}
		victims = append(victims, stat.ID)
	}

	deleted, err := cs.DeleteChunks(ctx, victims, cutoff)
	if err != nil {
		return Result{}, fmt.Errorf("gc: delete chunks: %w", err)
	}
	// After the chunk delete, so a backing is freed only once unreferenced.
	blobs, err := cs.ReclaimBlobs(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("gc: reclaim blobs: %w", err)
	}
	objects, err := cs.ReclaimObjects(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("gc: reclaim objects: %w", err)
	}
	return Result{ChunksDeleted: deleted, BlobsReclaimed: blobs, ObjectsReclaimed: objects}, nil
}

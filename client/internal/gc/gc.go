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

// fitSweepLead pushes the fit-loop sweep cutoff just past now, so a chunk that was
// promoted then had its snapshot forgotten in this same pass (its last_seen equal to
// now to the millisecond) is reclaimed immediately rather than lingering a full grace
// period. Reachability, not grace, protects live chunks in the post-commit fit path.
const fitSweepLead = time.Second

// FitToQuota forgets retained snapshots oldest-first and reclaims their chunks until
// the folder's physical usage fits its quota, returning the resulting usage. Run it
// after a write to prune history the write pushed over the cap.
func FitToQuota(ctx context.Context, m *model.Store, cs *chunkstore.Store, now time.Time) (int64, error) {
	return FitToTarget(ctx, m, cs, m.Quota(), now)
}

// FitToTarget forgets retained snapshots oldest-first and reclaims their chunks until
// the folder's physical usage fits target bytes, returning the resulting usage. A
// target <= 0 is treated as unlimited. It measures Chargeable and sweeps after each
// forget so superseded history is reclaimed at once, and never evicts current files, so
// it returns ErrQuotaExceeded when current data alone still exceeds target. Callers use
// a target below the quota to leave headroom for data about to be pulled. Call it only
// from a folder's serialized post-commit path: the sweep reclaims any unreachable chunk
// regardless of age, which is safe there because every just-committed chunk is already
// referenced (reachability protects it) and any current-data chunk is re-derivable from
// its working file.
func FitToTarget(ctx context.Context, m *model.Store, cs *chunkstore.Store, target int64, now time.Time) (int64, error) {
	used, err := Chargeable(ctx, m, cs)
	if err != nil {
		return 0, err
	}
	if target <= 0 || used <= target {
		return used, nil
	}
	sweepAt := now.Add(fitSweepLead)
	snaps, err := m.ListSnapshots(ctx)
	if err != nil {
		return used, err
	}
	for _, snap := range snaps {
		// Forget is root-keyed, so a recurring root or a concurrent prune may already be gone.
		if err := m.Forget(ctx, snap.Root); err != nil && !errors.Is(err, model.ErrSnapshotNotFound) {
			return used, err
		}
		if _, err := Sweep(ctx, m, cs, 0, sweepAt); err != nil {
			return used, err
		}
		if used, err = Chargeable(ctx, m, cs); err != nil {
			return used, err
		}
		if used <= target {
			return used, nil
		}
	}
	return used, model.ErrQuotaExceeded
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

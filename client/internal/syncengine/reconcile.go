package syncengine

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/GhentiLabs/Trove/client/internal/gc"
	"github.com/GhentiLabs/Trove/client/internal/hasher"
	"github.com/GhentiLabs/Trove/client/internal/manifest"
	"github.com/GhentiLabs/Trove/client/internal/model"
	"github.com/GhentiLabs/Trove/client/internal/snapshot"
	"github.com/GhentiLabs/Trove/client/internal/wire/wirepb"
)

// trigger records the latest announce and starts a reconcile if one is not already
// running; a concurrent announce just marks the folder dirty so the running loop
// reconciles again with the newest state.
func (fs *folderState) trigger(ctx context.Context, a announce) {
	fs.mu.Lock()
	fs.latest = a
	if fs.busy {
		fs.dirty = true
		fs.mu.Unlock()
		return
	}
	fs.busy = true
	fs.mu.Unlock()
	go fs.reconcileLoop(ctx)
}

func (fs *folderState) reconcileLoop(ctx context.Context) {
	for {
		fs.mu.Lock()
		a := fs.latest
		fs.dirty = false
		fs.mu.Unlock()

		if err := fs.runReconcile(ctx, a); err != nil && ctx.Err() == nil {
			fs.eng.log.Warn("syncengine: reconcile", "folder", fs.cfg.FolderID, "err", err)
		}

		fs.mu.Lock()
		if !fs.dirty || ctx.Err() != nil {
			fs.busy = false
			fs.mu.Unlock()
			return
		}
		fs.mu.Unlock()
	}
}

func (fs *folderState) runReconcile(ctx context.Context, a announce) error {
	m := fs.cfg.Model
	peer := fs.eng.sess.PeerNodeID()

	cur, err := m.CurrentRoot(ctx)
	if err != nil {
		return err
	}
	if cur == a.root {
		ep, hw, ok, err := m.LoadCursor(ctx, fs.cfg.FolderID, peer)
		if err != nil {
			return err
		}
		if !ok || ep != a.epoch || hw != a.highWater {
			if err := m.AdvanceCursor(ctx, fs.cfg.FolderID, peer, a.epoch, a.highWater); err != nil {
				return err
			}
		}
		fs.cfg.Health.clear(peer)
		fs.markConverged(ctx, cur, a.epoch, a.highWater)
		return nil
	}

	ep, hw, ok, err := m.LoadCursor(ctx, fs.cfg.FolderID, peer)
	if err != nil {
		return err
	}
	var since int64
	if ok && ep == a.epoch {
		since = hw
	}

	// Pull the delta a page at a time. Two cursors move independently: the read cursor
	// (since, offset) advances to the end of the owner's log every reconcile so later
	// deletions are always seen, while the persisted cursor is pinned at the first page
	// whose net-growth change the pledge cannot hold — so a skipped addition is never
	// lost and is re-offered next round. Deletions and net-shrinking changes are always
	// applied for the space they free. The read cursor must strictly advance and the page
	// count is capped, so a buggy or hostile peer cannot loop the replica forever. A
	// manifest whose chunk list spans pages is accumulated in carry and decided only once
	// fully received.
	var offset int64
	var carry *carryState
	pin := since
	var skipped bool
	var short int64
	for pages := 0; ; pages++ {
		if pages >= maxDeltaPages {
			return fmt.Errorf("syncengine: delta exceeded %d pages for %q", maxDeltaPages, fs.cfg.FolderID)
		}
		res, err := fs.applyPage(ctx, a.epoch, since, offset, carry, pin, skipped, short)
		if err != nil {
			return err
		}
		if res.complete {
			if res.skipped {
				if was, _ := fs.cfg.Health.Maxed(); !was {
					fs.eng.log.Warn("syncengine: folder maxed out; cannot take the latest sync within its pledge",
						"folder", fs.cfg.FolderID, "quota", m.Quota(), "short", res.short)
				}
				fs.cfg.Health.setMaxed(peer, res.short)
				return nil
			}
			root, err := m.CurrentRoot(ctx)
			if err != nil {
				return err
			}
			fs.markConverged(ctx, root, a.epoch, res.pin)
			return nil
		}
		if res.since < since || (res.since == since && res.offset <= offset) {
			return fmt.Errorf("syncengine: delta cursor did not advance past (%d,%d) for %q", since, offset, fs.cfg.FolderID)
		}
		since, offset, carry, pin, skipped, short = res.since, res.offset, res.carry, res.pin, res.skipped, res.short
	}
}

// markConverged records that this node reached root over the peer's lineage at (epoch,
// highWater) and reports it to the peer. Both writes are best-effort; a dropped receipt is
// re-sent on the next reconcile, so it never fails the reconcile.
func (fs *folderState) markConverged(ctx context.Context, root snapshot.Root, epoch uint64, highWater int64) {
	peer := fs.eng.sess.PeerNodeID()
	if err := fs.cfg.Model.RecordReceipt(ctx, model.LocalSync, model.Receipt{
		PeerID: peer, Root: root, Epoch: epoch, HighWater: highWater, SyncedAt: time.Now(),
	}); err != nil {
		fs.eng.log.Warn("syncengine: record receipt", "folder", fs.cfg.FolderID, "err", err)
	}
	if err := fs.eng.sess.Send(&wirepb.SyncReceipt{
		FolderId:          fs.cfg.FolderID,
		SnapshotRoot:      root.Bytes(),
		IndexEpochId:      epoch,
		HighWaterSequence: highWater,
	}); err != nil {
		fs.eng.log.Debug("syncengine: send receipt", "folder", fs.cfg.FolderID, "peer", peer, "err", err)
	}
	if fs.eng.onConverged != nil {
		fs.eng.onConverged(fs.cfg.FolderID, root, epoch, highWater)
	}
}

// carryState accumulates the chunk refs of a manifest whose list spans several pages,
// until the final page completes it.
type carryState struct {
	meta   *wirepb.RemoteManifest
	chunks []*wirepb.ChunkRef
}

type pageResult struct {
	since    int64 // read cursor: sequence consumed from the owner's log
	offset   int64 // read cursor: chunk offset within an in-progress manifest
	carry    *carryState
	complete bool
	// pin is the persisted peer cursor: the high-water through which every change is
	// applied, held back at the first page with a refused net-growth change.
	pin int64
	// skipped is set once this reconcile refuses a net-growth change for the pledge; the
	// folder is then reported maxed and the pin no longer advances.
	skipped bool
	// short is the shortfall of the refused end-state over the pledge, when skipped.
	short int64
}

func (fs *folderState) applyPage(ctx context.Context, epoch uint64, since, offset int64, carry *carryState, pin int64, skipped bool, short int64) (pageResult, error) {
	reqCtx, cancel := context.WithTimeout(ctx, deltaTimeout)
	defer cancel()

	delta, err := fs.request(reqCtx, epoch, since, offset)
	if err != nil {
		return pageResult{}, err
	}
	wms := delta.GetManifests()
	newSince := delta.GetHighWaterSequence()

	// A continuation page carries the next chunk-ref slice of a single in-progress
	// manifest. Accumulate the refs only; the file's full size is unknown until the last
	// slice, so admission and the chunk pull are deferred to completion. This keeps an
	// over-pledge file from writing chunks it will then refuse, and lets the read cursor
	// advance past it so later deletions still apply.
	if offset > 0 || carry != nil || (len(wms) == 1 && wms[0].GetMoreChunks()) {
		if len(wms) == 0 {
			return pageResult{since: newSince, offset: delta.GetHighWaterChunkOffset(), complete: delta.GetComplete(), pin: pin, skipped: skipped, short: short}, nil
		}
		wm := wms[0]
		if carry == nil {
			carry = &carryState{meta: wm}
		} else if !bytes.Equal(wm.GetManifestId(), carry.meta.GetManifestId()) {
			// The in-progress file was replaced or deleted mid-transfer, so the owner is now
			// serving a different manifest at this offset. Abandon the carry; the next
			// reconcile re-reads the current row cleanly from the pin.
			return pageResult{}, fmt.Errorf("syncengine: carry manifest changed mid-transfer for %q", fs.cfg.FolderID)
		}
		carry.chunks = append(carry.chunks, wm.GetChunks()...)
		if wm.GetMoreChunks() {
			return pageResult{since: newSince, offset: delta.GetHighWaterChunkOffset(), carry: carry, pin: pin, skipped: skipped, short: short}, nil
		}
		carry.meta.Chunks = carry.chunks
		carry.meta.MoreChunks = false
		batch, err := convertManifests([]*wirepb.RemoteManifest{carry.meta})
		if err != nil {
			return pageResult{}, err
		}
		return fs.applyOrSkip(ctx, batch, epoch, newSince, pin, skipped, short, delta.GetComplete())
	}

	batch, err := convertManifests(wms)
	if err != nil {
		return pageResult{}, err
	}
	return fs.applyOrSkip(ctx, batch, epoch, newSince, pin, skipped, short, delta.GetComplete())
}

// applyOrSkip applies a page under the folder's pledge. Net-free manifests (deletions,
// directories, symlinks, and rewrites that do not grow the working set) are always
// applied. The page's net-growth manifests are admitted as a group against the projected
// working-set size; if they fit, the whole page applies and the cursor advances, otherwise
// they are skipped, the salvaged net-free changes commit at the pinned high-water, and the
// folder is reported maxed. History is pruned to keep total stored bytes within the pledge
// by the fit pass at the end of applyAt.
func (fs *folderState) applyOrSkip(ctx context.Context, batch []model.RemoteManifest, epoch uint64, pageHigh, pin int64, skipped bool, short int64, complete bool) (pageResult, error) {
	var free, costly []model.RemoteManifest
	var freeDelta, costlyDelta int64
	for _, rm := range batch {
		d, err := fs.manifestDelta(ctx, rm)
		if err != nil {
			return pageResult{}, err
		}
		if netFree(rm, d) {
			free = append(free, rm)
			freeDelta += d
		} else {
			costly = append(costly, rm)
			costlyDelta += d
		}
	}

	// A page whose net-growth changes have already been refused earlier this reconcile
	// salvages only its net-free changes and holds the cursor at the pin; otherwise the
	// whole page applies unless its net growth overruns the pledge, in which case the
	// net-free changes still apply and the pin freezes here.
	applied := batch
	pagePin := pageHigh
	quota := fs.cfg.Model.Quota()
	// Charge real on-disk bytes, not logical size: a current file costs CurrentDataFactor
	// times its size (2 without reflink, where it is stored as a physical-copy clone).
	factor := fs.cfg.Chunks.CurrentDataFactor()
	if skipped {
		applied = free
		pagePin = pin
		short += factor * costlyDelta // this page's refused growth adds to the shortfall
	} else if quota > 0 && len(costly) > 0 {
		working, err := fs.cfg.Model.WorkingBytes(ctx)
		if err != nil {
			return pageResult{}, err
		}
		// History can always be pruned away, so the floor the pledge must hold is the
		// projected working set at that factor.
		if projected := factor * (working + freeDelta + costlyDelta); projected > quota {
			applied = free
			pagePin = pin
			skipped = true
			short = projected - quota
		}
	}

	peer := fs.eng.sess.PeerNodeID()
	// Clear the maxed mark on the completing page that skipped nothing, before its commit
	// makes the converged root observable, so a client polling status never sees the
	// folder converged yet still flagged maxed. Intermediate and skipped pages leave the
	// mark alone, so it stays sticky until the sync it refused fully lands.
	if complete && !skipped {
		fs.cfg.Health.clear(peer)
	}

	if len(applied) > 0 {
		if err := fs.cfg.Coord.pull(ctx, pullRefs(applied), peer); err != nil {
			return pageResult{}, err
		}
		if err := fs.applyAt(ctx, applied, epoch, pagePin); err != nil {
			return pageResult{}, err
		}
		// Resolution can commit more than admission charged (a conflict copy of a concurrent
		// edit, or a superseding version that keeps a delete's bytes), so the folder can end
		// over its pledge even on an admitted page. Measure the real on-disk size after the
		// fit pass and report any overshoot: it never exceeds silently.
		if quota > 0 {
			used, err := gc.Chargeable(ctx, fs.cfg.Model, fs.cfg.Chunks)
			if err != nil {
				return pageResult{}, err
			}
			if used > quota {
				fs.cfg.Health.setMaxed(peer, used-quota)
			}
		}
	}
	return pageResult{since: pageHigh, complete: complete, pin: pagePin, skipped: skipped, short: short}, nil
}

// manifestDelta is the change in the folder's working-set size that applying rm would
// cause: the incoming version's size (zero for a deletion) minus the size of the version
// this path currently holds.
func (fs *folderState) manifestDelta(ctx context.Context, rm model.RemoteManifest) (int64, error) {
	var newSize int64
	if !rm.Deleted {
		newSize = rm.Metadata.Size
	}
	sig, ok, err := fs.cfg.Model.Stat(ctx, rm.Manifest.Path)
	if err != nil {
		return 0, err
	}
	var curSize int64
	if ok && !sig.Deleted {
		curSize = sig.Size
	}
	return newSize - curSize, nil
}

// netFree reports whether applying rm cannot grow the folder: a deletion, a directory or
// symlink, or a regular file whose new content is no larger than what the path holds. Such
// changes are always admitted so they can free space on a maxed node.
func netFree(rm model.RemoteManifest, delta int64) bool {
	return rm.Deleted || rm.Manifest.Kind != manifest.KindRegular || delta <= 0
}

// pullRefs gathers the chunk references to fetch for a batch: the chunks of every live
// regular file in it. Deletions, directories, and symlinks contribute none.
func pullRefs(batch []model.RemoteManifest) []manifest.ChunkRef {
	var pull []manifest.ChunkRef
	for _, rm := range batch {
		if !rm.Deleted && rm.Manifest.Kind == manifest.KindRegular {
			pull = append(pull, rm.Manifest.Chunks...)
		}
	}
	return pull
}

// request registers a one-shot reply sink, sends a ManifestRequest, and waits for
// the matching ManifestDelta.
func (fs *folderState) request(ctx context.Context, epoch uint64, since, offset int64) (*wirepb.ManifestDelta, error) {
	ch := make(chan *wirepb.ManifestDelta, 1)
	fs.mu.Lock()
	fs.reply = ch
	fs.mu.Unlock()
	defer func() {
		fs.mu.Lock()
		fs.reply = nil
		fs.mu.Unlock()
	}()

	req := &wirepb.ManifestRequest{FolderId: fs.cfg.FolderID, IndexEpochId: epoch, SinceSequence: since, SinceChunkOffset: offset}
	if err := fs.eng.sess.Send(req); err != nil {
		return nil, fmt.Errorf("syncengine: send manifest request: %w", err)
	}
	select {
	case d := <-ch:
		return d, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// deliver hands a ManifestDelta to the waiting reconcile, dropping it if none is
// outstanding (at most one request per folder is ever in flight).
func (fs *folderState) deliver(d *wirepb.ManifestDelta) {
	fs.mu.Lock()
	ch := fs.reply
	fs.mu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- d:
	default:
	}
}

// convertManifests decodes a delta into the model apply batch.
func convertManifests(wms []*wirepb.RemoteManifest) ([]model.RemoteManifest, error) {
	batch := make([]model.RemoteManifest, 0, len(wms))
	for _, wm := range wms {
		chunks := make([]manifest.ChunkRef, len(wm.GetChunks()))
		for i, c := range wm.GetChunks() {
			id, err := hasher.FromBytes(c.GetChunkId())
			if err != nil {
				return nil, fmt.Errorf("syncengine: chunk id: %w", err)
			}
			chunks[i] = manifest.ChunkRef{ID: id, Length: c.GetLength()}
		}
		id, err := manifest.IDFromBytes(wm.GetManifestId())
		if err != nil {
			return nil, fmt.Errorf("syncengine: manifest id: %w", err)
		}
		vv, err := parseVector(wm.GetVersionVector())
		if err != nil {
			return nil, fmt.Errorf("syncengine: version vector: %w", err)
		}
		m := manifest.Manifest{
			Kind:          manifest.Kind(wm.GetKind()),
			Path:          wm.GetPath(),
			Mode:          wm.GetMode(),
			SymlinkTarget: wm.GetSymlinkTarget(),
			Chunks:        chunks,
		}
		rm := model.RemoteManifest{
			Manifest:   m,
			ID:         id,
			Version:    vv,
			Author:     wm.GetAuthor(),
			AuthoredAt: time.UnixMilli(wm.GetAuthoredMs()),
			Deleted:    wm.GetDeleted(),
			Metadata:   model.Metadata{Size: totalLength(chunks), Mtime: time.Now()},
		}
		if rm.Deleted {
			rm.DeletedAt = time.UnixMilli(wm.GetDeletedMs())
			if wm.GetDeletedMs() == 0 {
				rm.DeletedAt = time.Now() // a missing timestamp must not expire in the past
			}
		}
		batch = append(batch, rm)
	}
	return batch, nil
}

func parseVector(b []byte) (manifest.VersionVector, error) {
	if len(b) == 0 {
		return manifest.VersionVector{}, nil
	}
	return manifest.ParseVector(b)
}

func totalLength(chunks []manifest.ChunkRef) int64 {
	var n int64
	for _, c := range chunks {
		n += c.Length
	}
	return n
}

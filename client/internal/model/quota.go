package model

import (
	"context"
	"errors"
)

// ErrQuotaExceeded reports that a folder's current data alone exceeds its quota.
var ErrQuotaExceeded = errors.New("model: folder quota exceeded")

// ReachableLogicalBytes sums the plaintext length of the distinct chunks the current
// manifests or any retained snapshot reference: the deduped logical size of everything
// retained. Physical quota accounting lives in gc.Chargeable.
func (s *Store) ReachableLogicalBytes(ctx context.Context) (int64, error) {
	return s.logicalBytesFor(ctx, reachableManifests)
}

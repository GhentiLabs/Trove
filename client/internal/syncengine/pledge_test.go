package syncengine

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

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

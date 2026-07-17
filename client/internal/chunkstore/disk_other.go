//go:build !unix

package chunkstore

// sameFilesystem is unavailable off Unix. The safe assumption for a hard pledge is that
// root and objectDir are not on one filesystem, so probeReflink treats the clone as a full
// physical copy and admission charges the larger 2x on-disk cost.
func sameFilesystem(_, _ string) (bool, error) { return false, nil }

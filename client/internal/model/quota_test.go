package model

import (
	"context"
	"testing"
)

func TestReachableLogicalBytes(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	mustPut(t, s, regular("a.txt", "0123456789"), Metadata{Size: 10})
	if got := reachable(t, s); got != 10 {
		t.Fatalf("reachable after put = %d, want 10", got)
	}
	if _, err := s.Cut(ctx); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	mustPut(t, s, regular("a.txt", "abcdefghij"), Metadata{Size: 10})
	if got := reachable(t, s); got != 20 {
		t.Fatalf("reachable after edit = %d, want 20 (current + snapshot history)", got)
	}
}

func TestWorkingBytes(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()

	mustPut(t, s, regular("a.txt", "0123456789"), Metadata{Size: 10})
	mustPut(t, s, regular("b.txt", "abcde"), Metadata{Size: 5})
	if got, err := s.WorkingBytes(ctx); err != nil || got != 15 {
		t.Fatalf("WorkingBytes = %d err=%v, want 15", got, err)
	}
	// A snapshot's retained history does not add to the working (current) total.
	if _, err := s.Cut(ctx); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	mustPut(t, s, regular("a.txt", "XYZ"), Metadata{Size: 3})
	if got, err := s.WorkingBytes(ctx); err != nil || got != 8 {
		t.Fatalf("WorkingBytes after edit = %d err=%v, want 8 (current files only)", got, err)
	}
}

func reachable(t *testing.T, s *Store) int64 {
	t.Helper()
	n, err := s.ReachableLogicalBytes(context.Background())
	if err != nil {
		t.Fatalf("ReachableLogicalBytes: %v", err)
	}
	return n
}

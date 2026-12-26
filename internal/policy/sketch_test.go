package policy

import "testing"

func TestSketchAgesAfterTenRequestsPerSlot(t *testing.T) {
	s := newSketch(16)
	for n := 1; n <= 240; n++ {
		s.record("hot")
		if n == 159 && s.estimate("hot") != 159 {
			t.Fatalf("before reset: got %d, want 159", s.estimate("hot"))
		}
		if (n == 160 || n == 240) && s.estimate("hot") != 80 {
			t.Fatalf("after %d requests: got %d, want 80", n, s.estimate("hot"))
		}
	}
}

func TestSketchSaturatesBeforeAging(t *testing.T) {
	s := newSketch(32)
	for range 319 {
		s.record("hot")
	}
	if got := s.estimate("hot"); got != 255 {
		t.Fatalf("before aging = %d, want 255", got)
	}
	s.record("hot")
	if got := s.estimate("hot"); got != 127 {
		t.Fatalf("after aging = %d, want 127", got)
	}
}

func TestSketchBoundsMemory(t *testing.T) {
	for _, tc := range []struct{ capacity, width int }{{1, 256}, {257, 512}, {1 << 25, 1 << 20}} {
		s := newSketch(tc.capacity)
		for i, row := range s.rows {
			if len(row) != tc.width {
				t.Errorf("capacity %d: row %d has %d counters, want %d", tc.capacity, i, len(row), tc.width)
			}
		}
	}
}

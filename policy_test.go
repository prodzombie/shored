package shored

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

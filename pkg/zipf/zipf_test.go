package zipf

import (
	"errors"
	"math"
	"math/rand"
	"testing"
)

func TestDetermenism(t *testing.T) {
	dist, err := New(16000, 0.8)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	r1 := rand.New(rand.NewSource(42))
	r2 := rand.New(rand.NewSource(42))

	buf1 := make([]int32, 4)
	buf2 := make([]int32, 4)

	for i := 0; i < 1000; i++ {
		s1, err1 := dist.SampleSet(r1, 4, buf1)
		s2, err2 := dist.SampleSet(r2, 4, buf2)
		if err1 != nil || err2 != nil {
			t.Fatalf("unexpected errorL %v, %v", err1, err2)
		}
		for j := range s1 {
			if s1[j] != s2[j] {
				t.Fatalf("mismatch at iter %d, idx %d: %d != %d", i, j, s1[j], s2[j])
			}
		}
	}
}

func TestKeffAboveMarginalAtM4(t *testing.T) {
	cases := []struct{ s, want float64 }{{0.80, 422.5}, {0.94, 120.7}}
	for _, c := range cases {
		dist, err := New(16000, c.s)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		marg := dist.KeffMarginal()
		counter := NewCounter(16000, 4)
		r := rand.New(rand.NewSource(12345))
		buf := make([]int32, 4)
		for i := 0; i < 400_000; i++ {
			set, err := dist.SampleSet(r, 4, buf)
			if err != nil {
				t.Fatalf("SampleSet: %v", err)
			}
			counter.Add(set)
		}
		got, _ := counter.Keff()
		t.Logf("s=%.2f: marginal=%.1f measured=%.1f excess=%+.1f%%", c.s, marg, got, 100*(got/marg-1))
		if got <= marg || math.Abs(got/c.want-1) > 0.015 {
			t.Fatalf("s=%.2f: measured %.1f, want > %.1f and %.1f ± 1.5%%", c.s, got, marg, c.want)
		}
	}
}

func TestKeffMarginalAtM1(t *testing.T) {
	const k = 16000
	const s = 0.8
	dist, err := New(k, s)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	expected := dist.KeffMarginal() // ~400.4
	counter := NewCounter(k, 1)
	r := rand.New(rand.NewSource(12345))
	buf := make([]int32, 1)

	const iters = 2_000_000
	for i := 0; i < iters; i++ {
		set, err := dist.SampleSet(r, 1, buf)
		if err != nil {
			t.Fatalf("SampleSet failed: %v", err)
		}
		counter.Add(set)
	}

	measured, _ := counter.Keff()
	relDiff := math.Abs(measured-expected) / expected
	t.Logf("m=1: measured=%.2f, expected=%.2f, relDiff=%.4f", measured, expected, relDiff)

	if relDiff > 0.015 {
		t.Fatalf("Keff at m=1 diverged: got %.2f, want %.2f (rel diff %.4f)", measured, expected, relDiff)
	}
}

func BenchmarkSampleSet(b *testing.B) {
	dist, err := New(16000, 0.8)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	r := rand.New(rand.NewSource(42))
	dst := make([]int32, 4)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := dist.SampleSet(r, 4, dst)
		if err != nil {
			b.Fatalf("SampleSet error: %v", err)
		}
	}
}

func TestSampleSetInvariants(t *testing.T) {
	const k = 16000
	const s = 0.8
	const iters = 100_000
	dist, err := New(k, s)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	r := rand.New(rand.NewSource(42))

	mList := []int{1, 2, 3, 4, 6}

	for _, val := range mList {
		buf := make([]int32, val)
		for i := 0; i < iters; i++ {
			res, err := dist.SampleSet(r, val, buf)

			if err != nil {
				t.Fatalf("SampleSet error: %v", err)
			}

			if len(res) != val {
				t.Fatalf("Mismatched length: got %d, want %d", len(res), val)
			}

			for j := 0; j < val; j++ {
				if res[j] < 1 || res[j] > int32(k) {
					t.Fatalf("id out of bounds [1, %d]: got %d", k, res[j])
				}
				if j > 0 && res[j] <= res[j-1] {
					t.Fatalf("not strictly increasing: res[%d]=%d <= res[%d]=%d", j, res[j], j-1, res[j-1])
				}
			}
		}
	}
}

func TestTooManyAttempts(t *testing.T) {
	dist, err := New(6, 8)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := rand.New(rand.NewSource(42))
	_, err = dist.SampleSet(r, 6, make([]int32, 6))
	if !errors.Is(err, ErrTooManyAttempts) {
		t.Fatalf("want ErrTooManyAttempts, got %v", err)
	}
}

func TestUniformLimit(t *testing.T) {
	const k = 16000
	dist, err := New(k, 1e-6)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	counter := NewCounter(k, 1)
	r := rand.New(rand.NewSource(7))
	buf := make([]int32, 1)
	for i := 0; i < 400_000; i++ {
		set, err := dist.SampleSet(r, 1, buf)
		if err != nil {
			t.Fatalf("SampleSet: %v", err)
		}
		counter.Add(set)
	}
	got, _ := counter.Keff()
	t.Logf("s→0, m=1: K_eff=%.0f (K=%d)", got, k)
	if math.Abs(got/k-1) > 0.02 {
		t.Fatalf("K_eff=%.0f, want %d ± 2%%", got, k)
	}
}

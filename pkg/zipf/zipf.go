package zipf

import (
	"errors"
	"math"
	"math/rand"
	"slices"
	"sort"
)

var ErrTooManyAttempts = errors.New("zipf: too many attempts to sample unique set")

type Dist struct {
	cdf []float64
	k   int32
	s   float64
}

func New(k int32, s float64) (*Dist, error) {
	if k <= 0 {
		return nil, errors.New("zipf: k must be positive")
	}
	if s <= 0 || math.IsNaN(s) || math.IsInf(s, 0) {
		return nil, errors.New("zipf: s must be positive and finite")
	}

	cdf := make([]float64, k)
	var sum float64

	for i := int32(0); i < k; i++ {
		w := math.Pow(float64(i+1), -s)
		sum += w
		cdf[i] = sum
	}

	invSum := 1.0 / sum
	for i := int32(0); i < k-1; i++ {
		cdf[i] *= invSum
	}

	cdf[k-1] = 1.0

	return &Dist{cdf, k, s}, nil
}

func (d *Dist) K() int32   { return d.k }
func (d *Dist) S() float64 { return d.s }

func (d *Dist) Sample(r *rand.Rand) int32 {
	u := r.Float64()
	idx := sort.SearchFloat64s(d.cdf, u)
	return int32(idx + 1)
}

func (d *Dist) KeffMarginal() float64 {
	var sumSq float64
	var prev float64
	for _, c := range d.cdf {
		p := c - prev
		sumSq += p * p
		prev = c
	}
	return 1.0 / sumSq
}

func (d *Dist) SampleSet(r *rand.Rand, m int, dst []int32) ([]int32, error) {
	const maxAttempts = 100

	if m <= 0 || m > int(d.k) {
		return nil, errors.New("zipf: m must be in range k and greater or equal zero")
	}
	if cap(dst) < m {
		dst = make([]int32, 0, m)
	} else {
		dst = dst[:0]
	}

	for i := 0; i < maxAttempts; i++ {
		var id = d.Sample(r)

		var exist bool = false
		if slices.Contains(dst, id) {
			exist = true
		}
		if !exist {
			dst = append(dst, id)
			slices.Sort(dst)
			if len(dst) == m {
				return dst, nil
			}
		}
	}
	return nil, ErrTooManyAttempts
}

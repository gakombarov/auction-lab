package zipf

import "errors"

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
}

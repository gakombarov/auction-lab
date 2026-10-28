package zipf

import "math"

type Counter struct {
	k      int32
	m      int
	counts []int64
	total  int64
	sumSq  int64
}

func NewCounter(k int32, m int) *Counter {
	return &Counter{
		k:      k,
		m:      m,
		counts: make([]int64, k),
	}
}

func (c *Counter) Add(ids []int32) {
	if len(ids) != c.m {
		panic("zipf: Counter.Add: len(ids) != m")
	}
	for _, id := range ids {
		prev := c.counts[id-1]
		c.counts[id-1]++
		c.total += 1
		c.sumSq += 2*prev + 1
	}
}

func (c *Counter) Keff() (keff float64, total int64) {
	if c.total <= int64(c.m) {
		return math.NaN(), c.total
	}
	if c.sumSq == c.total {
		return math.Inf(1), c.total
	}
	t := float64(c.total)
	return t * (t - float64(c.m)) / float64(c.sumSq-c.total), c.total
}

func (c *Counter) Reset() {
	c.total = 0
	c.sumSq = 0
	clear(c.counts)
}

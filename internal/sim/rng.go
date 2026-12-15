package sim

import "math/rand/v2"

// RNG is a seeded pseudo-random source. The same seed yields the same
// sequence on every platform, which keeps runs reproducible.
type RNG struct {
	r *rand.Rand
}

// NewRNG returns a source seeded with seed.
func NewRNG(seed uint64) *RNG {
	return &RNG{r: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))} // #nosec G404 -- simulation, not cryptography
}

// Range returns a value in [lo, hi). It returns lo when hi <= lo.
func (g *RNG) Range(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + g.r.Int64N(hi-lo)
}

// Intn returns a value in [0, n). It returns 0 when n <= 0.
func (g *RNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return g.r.IntN(n)
}

// Chance reports true with probability p.
func (g *RNG) Chance(p float64) bool {
	if p <= 0 {
		return false
	}
	if p >= 1 {
		return true
	}
	return g.r.Float64() < p
}

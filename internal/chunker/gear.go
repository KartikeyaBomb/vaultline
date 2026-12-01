package chunker

// gearSeed seeds the gear table. Changing it changes every chunk boundary.
const gearSeed = 0x7661756c746c696e // "vaultlin"

// gear maps each byte value to a pseudo-random 64-bit number for the rolling
// hash. It is generated with SplitMix64 rather than math/rand so the table
// can't change with the Go version.
var gear = func() (t [256]uint64) {
	s := uint64(gearSeed)
	for i := range t {
		s += 0x9e3779b97f4a7c15
		z := s
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		t[i] = z ^ (z >> 31)
	}
	return t
}()

package store

// Subscribe returns a channel of committed writes and a cancel func. Slow subscribers miss events rather than block writers.
func (s *Store) Subscribe() (<-chan Written, func()) {
	ch := make(chan Written, 64)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	return ch, func() { s.mu.Lock(); delete(s.subs, ch); s.mu.Unlock() }
}

func (s *Store) broadcast(w Written) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- w:
		default:
		}
	}
}

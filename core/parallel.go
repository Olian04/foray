package core

import "sync"

// parallel runs fn over items with at most limit calls in flight and returns
// the results in item order.
func parallel[T, R any](items []T, limit int, fn func(T) R) []R {
	if limit <= 0 {
		limit = 8
	}
	out := make([]R, len(items))
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i, it := range items {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			out[i] = fn(it)
		}()
	}
	wg.Wait()
	return out
}

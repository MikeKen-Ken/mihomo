package queue

import (
	"sync"
	"testing"
)

func TestQueueConcurrentSingleItem(t *testing.T) {
	q := New[int](16)
	var wg sync.WaitGroup
	const workers = 16
	const iters = 500

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				q.Put(id*iters + i)
				_ = q.Last()
				_ = q.Pop()
				_ = q.Len()
				_ = q.Copy()
			}
		}(w)
	}
	wg.Wait()
}

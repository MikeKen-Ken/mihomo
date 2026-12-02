package observable

import (
	"sync"
)

type Subscription[T any] <-chan T

type Subscriber[T any] struct {
	buffer chan T
	filter func(T) bool
	once   sync.Once
}

func (s *Subscriber[T]) Emit(item T) {
	if s.filter != nil && !s.filter(item) {
		return
	}
	select {
	case s.buffer <- item:
	default:
	}
}

func (s *Subscriber[T]) Out() Subscription[T] {
	return s.buffer
}

func (s *Subscriber[T]) Close() {
	s.once.Do(func() {
		close(s.buffer)
	})
}

func newSubscriber[T any](filter func(T) bool) *Subscriber[T] {
	sub := &Subscriber[T]{
		buffer: make(chan T, 200),
		filter: filter,
	}
	return sub
}

//go:build !cmfa

package adapter

import (
	"sync"
	"time"
)

const (
	desktopStatsBatchLimit     = 64
	desktopStatsMaxPendingCap  = 256
	desktopStatsBatchWindow    = 2 * time.Millisecond
	desktopAsyncFlushDelay     = 15 * time.Second
)

type desktopStatsSample struct {
	name           string
	delay, timeout int
	success        bool
	throughputKbps int64
	at             time.Time
	asyncBuffered  bool
}

type desktopStatsRequest struct {
	sample    desktopStatsSample
	samples   []desktopStatsSample
	done      chan struct{}
	flushOnly bool
}

type desktopStatsBatchWriter struct {
	once     sync.Once
	started  sync.Mutex
	isUp     bool
	requests chan desktopStatsRequest
}

var desktopStatsWriter desktopStatsBatchWriter

func (w *desktopStatsBatchWriter) ensureStarted() {
	w.once.Do(func() {
		// At most 64 queued and 64 in the current transaction. Producers
		// apply backpressure for sync writes, while async writes never block callers.
		w.requests = make(chan desktopStatsRequest, desktopStatsBatchLimit)
		w.started.Lock()
		w.isUp = true
		w.started.Unlock()
		go runDesktopStatsBatchesWithFlush(w.requests, persistDesktopStatsBatch, desktopAsyncFlushDelay)
	})
}

func (w *desktopStatsBatchWriter) record(sample desktopStatsSample) {
	w.ensureStarted()
	done := make(chan struct{})
	w.requests <- desktopStatsRequest{sample: sample, done: done}
	<-done
}

func (w *desktopStatsBatchWriter) recordAsync(sample desktopStatsSample) {
	w.ensureStarted()
	select {
	case w.requests <- desktopStatsRequest{sample: sample}:
	default:
	}
}

func (w *desktopStatsBatchWriter) recordBatch(samples []desktopStatsSample) {
	if len(samples) == 0 {
		return
	}
	w.ensureStarted()
	done := make(chan struct{})
	w.requests <- desktopStatsRequest{samples: samples, done: done}
	<-done
}

func (w *desktopStatsBatchWriter) flush() {
	w.started.Lock()
	up := w.isUp
	w.started.Unlock()
	if !up {
		return
	}
	done := make(chan struct{})
	w.requests <- desktopStatsRequest{flushOnly: true, done: done}
	<-done
}

func stopDesktopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func runDesktopStatsBatches(requests <-chan desktopStatsRequest, persist func([]desktopStatsSample)) {
	runDesktopStatsBatchesWithFlush(requests, persist, 0)
}

func runDesktopStatsBatchesWithFlush(
	requests <-chan desktopStatsRequest,
	persist func([]desktopStatsSample),
	asyncFlushDelay time.Duration,
) {
	timer := time.NewTimer(desktopStatsBatchWindow)
	stopDesktopTimer(timer)
	defer timer.Stop()

	var debounceTimer *time.Timer
	var debounceC <-chan time.Time
	var pending []desktopStatsSample

	flushPending := func(extra []desktopStatsSample) {
		if len(pending) == 0 && len(extra) == 0 {
			return
		}
		combined := make([]desktopStatsSample, 0, len(pending)+len(extra))
		combined = append(combined, pending...)
		combined = append(combined, extra...)
		pending = nil
		persist(combined)
	}

	for {
		var first desktopStatsRequest
		var ok bool
		select {
		case first, ok = <-requests:
			if !ok {
				stopDesktopTimer(debounceTimer)
				flushPending(nil)
				return
			}
		case <-debounceC:
			debounceTimer = nil
			debounceC = nil
			flushPending(nil)
			continue
		}

		batch := []desktopStatsRequest{first}
		timer.Reset(desktopStatsBatchWindow)
	collect:
		for len(batch) < desktopStatsBatchLimit {
			select {
			case request, ok := <-requests:
				if !ok {
					break collect
				}
				batch = append(batch, request)
			case <-timer.C:
				break collect
			}
		}
		stopDesktopTimer(timer)

		hasSync := false
		samples := make([]desktopStatsSample, 0, len(batch))
		for _, request := range batch {
			if request.done != nil {
				hasSync = true
			}
			if !request.flushOnly {
				if len(request.samples) > 0 {
					samples = append(samples, request.samples...)
				} else {
					samples = append(samples, request.sample)
				}
			}
		}

		if hasSync || asyncFlushDelay <= 0 {
			stopDesktopTimer(debounceTimer)
			debounceTimer = nil
			debounceC = nil
			flushPending(samples)
			for _, request := range batch {
				if request.done != nil {
					close(request.done)
				}
			}
		} else {
			for i := range samples {
				samples[i].asyncBuffered = true
			}
			pending = append(pending, samples...)
			if len(pending) >= desktopStatsMaxPendingCap {
				stopDesktopTimer(debounceTimer)
				debounceTimer = nil
				debounceC = nil
				flushPending(nil)
			} else if debounceTimer == nil && len(pending) > 0 {
				debounceTimer = time.NewTimer(asyncFlushDelay)
				debounceC = debounceTimer.C
			}
		}
	}
}

//go:build !cmfa

package adapter

import (
	"sync"
	"time"
)

const desktopStatsBatchLimit = 64
const desktopStatsBatchWindow = 2 * time.Millisecond

type desktopStatsSample struct {
	name           string
	delay, timeout int
	success        bool
	throughputKbps int64
	at             time.Time
}

type desktopStatsRequest struct {
	sample desktopStatsSample
	done   chan struct{}
}

type desktopStatsBatchWriter struct {
	once     sync.Once
	requests chan desktopStatsRequest
}

var desktopStatsWriter desktopStatsBatchWriter

func (w *desktopStatsBatchWriter) ensureStarted() {
	w.once.Do(func() {
		// At most 64 queued and 64 in the current transaction. Producers
		// apply backpressure, and no completed URLTest has a deferred write.
		w.requests = make(chan desktopStatsRequest, desktopStatsBatchLimit)
		go runDesktopStatsBatches(w.requests, persistDesktopStatsBatch)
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

func runDesktopStatsBatches(requests <-chan desktopStatsRequest, persist func([]desktopStatsSample)) {
	timer := time.NewTimer(desktopStatsBatchWindow)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	for first := range requests {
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
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		samples := make([]desktopStatsSample, len(batch))
		for i, request := range batch {
			samples[i] = request.sample
		}
		persist(samples)
		for _, request := range batch {
			if request.done != nil {
				close(request.done)
			}
		}
	}
}

package provider

import (
	"fmt"
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestBaseProviderStrategyAtomicRace(t *testing.T) {
	bp := &baseProvider{}
	s1 := NewDomainStrategy()
	s1.Reset()
	s1.Insert("+.example.com")
	s1.FinishInsert()
	bp.storeStrategy(s1)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = bp.Count()
					_ = bp.MatchDomain("a.example.com")
					_, _ = bp.Match(&C.Metadata{Host: "a.example.com"}, C.RuleMatchHelper{})
					_ = bp.Strategy()
				}
			}
		}()
	}

	for i := 0; i < 50; i++ {
		s := NewDomainStrategy()
		s.Reset()
		s.Insert(fmt.Sprintf("+.d%d.example.com", i))
		s.FinishInsert()
		bp.storeStrategy(s)
	}
	close(stop)
	wg.Wait()
}

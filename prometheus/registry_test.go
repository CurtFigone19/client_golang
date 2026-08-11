package prometheus

import (
	"sync"
	"testing"
)

type dummyCollector struct{}
func (d *dummyCollector) Collect() []Metric { return nil }

func TestRegistryConcurrency(t *testing.T) {
	r := &Registry{collectors: make(map[string]Collector)}
	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			r.Register("c", &dummyCollector{})
			r.Unregister("c")
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			r.Gather()
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			r.Register("d", &dummyCollector{})
		}
	}()

	wg.Wait()
}
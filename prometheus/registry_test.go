package prometheus

import (
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

// TestRegistryConcurrency tests that concurrent Register, Unregister, and Gather
// calls do not cause data races or panics.
func TestRegistryConcurrency(t *testing.T) {
	reg := NewRegistry()
	var wg sync.WaitGroup
	
	// Dummy collector that implements the Collector interface.
	type dummyCollector struct{
		id int
	}
	func (d *dummyCollector) Describe(ch chan<- *dto.MetricFamily) {}
	func (d *dummyCollector) Collect(ch chan<- *dto.MetricFamily) {
		// Simulate some work.
		time.Sleep(time.Microsecond)
	}
	func (d *dummyCollector) String() string {
		return "dummy"
	}

	// Goroutine that continuously registers and unregisters collectors.
	registerUnregister := func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			c := &dummyCollector{id: i}
			reg.MustRegister(c)
			reg.Unregister(c)
		}
	}

	// Goroutine that continuously gathers metrics.
	gather := func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_, _ = reg.Gather()
		}
	}

	// Start multiple goroutines for each operation.
	const numGoroutines = 10
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go registerUnregister()
		wg.Add(1)
		go gather()
	}

	wg.Wait()
}

// TestRegistryGatherSnapshot ensures that Gather operates on a snapshot.
func TestRegistryGatherSnapshot(t *testing.T) {
	reg := NewRegistry()
	
	type slowCollector struct{
		id int
	}
	func (s *slowCollector) Describe(ch chan<- *dto.MetricFamily) {}
	func (s *slowCollector) Collect(ch chan<- *dto.MetricFamily) {
		time.Sleep(10 * time.Millisecond)
	}
	func (s *slowCollector) String() string {
		return "slow"
	}

	// Register a slow collector.
	slow := &slowCollector{id: 1}
	reg.MustRegister(slow)

	// Start a gather in a goroutine.
	done := make(chan struct{})
	go func() {
		_, _ = reg.Gather()
		close(done)
	}()

	// Give the gather time to take the snapshot and start collecting.
	time.Sleep(5 * time.Millisecond)

	// Unregister the slow collector while gather is in progress.
	reg.Unregister(slow)

	// Register a new fast collector.
	type fastCollector struct{}
	func (f *fastCollector) Describe(ch chan<- *dto.MetricFamily) {}
	func (f *fastCollector) Collect(ch chan<- *dto.MetricFamily) {
		ch <- &dto.MetricFamily{Name: protoString("fast")}
	}
	func (f *fastCollector) String() string {
		return "fast"
	}
	reg.MustRegister(&fastCollector{})

	// Wait for the gather to finish.
	<-done

	// If we reach here without a race or panic, the snapshot mechanism works.
}

func protoString(s string) *string {
	return &s
}

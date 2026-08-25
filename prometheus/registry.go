package prometheus

import (
	"sort"
	"sync"

	dto "github.com/prometheus/client_model/go"
)

// Registry registers Prometheus collectors and gathers their metrics.
// It uses a mutex to protect the internal map of collectors.
// The Gather method takes a snapshot of the collectors under a read lock
// to avoid holding the lock during the potentially slow Collect calls.
type Registry struct {
	mtx            sync.RWMutex
	collectorsByID map[uint64]Collector
	collectors     []Collector // sorted slice for deterministic iteration
	nextID         uint64
}

// NewRegistry creates a new Registry.
func NewRegistry() *Registry {
	return &Registry{
		collectorsByID: make(map[uint64]Collector),
	}
}

// Register registers a new Collector with the Registry.
func (r *Registry) Register(c Collector) error {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	return r.register(c)
}

// MustRegister registers the provided Collectors and panics on error.
func (r *Registry) MustRegister(cs ...Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

// Unregister unregisters the Collector that equals the provided one.
// It returns true if a Collector was unregistered.
func (r *Registry) Unregister(c Collector) bool {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	return r.unregister(c)
}

// Gather calls Collect on all registered collectors and returns the gathered metrics.
// It takes a snapshot of the collectors under a read lock to avoid blocking
// registrations/unregistrations during the potentially slow Collect calls.
func (r *Registry) Gather() ([]*dto.MetricFamily, error) {
	r.mtx.RLock()
	// Take a snapshot of the collectors slice.
	collectors := make([]Collector, len(r.collectors))
	copy(collectors, r.collectors)
	r.mtx.RUnlock()

	var mfs []*dto.MetricFamily
	for _, c := range collectors {
		ch := make(chan *dto.MetricFamily, 1)
		c.Collect(ch)
		close(ch)
		for mf := range ch {
			mfs = append(mfs, mf)
		}
	}
	return mfs, nil
}

// register adds the collector to the registry (must be called with write lock held).
func (r *Registry) register(c Collector) error {
	if c == nil {
		return ErrNilCollector
	}
	id := r.nextID
	r.nextID++
	r.collectorsByID[id] = c
	r.rebuildCollectorsSlice()
	return nil
}

// unregister removes the collector from the registry (must be called with write lock held).
func (r *Registry) unregister(c Collector) bool {
	for id, coll := range r.collectorsByID {
		if coll == c {
			delete(r.collectorsByID, id)
			r.rebuildCollectorsSlice()
			return true
		}
	}
	return false
}

// rebuildCollectorsSlice rebuilds the sorted collectors slice from the map.
// Must be called with write lock held.
func (r *Registry) rebuildCollectorsSlice() {
	r.collectors = make([]Collector, 0, len(r.collectorsByID))
	for _, c := range r.collectorsByID {
		r.collectors = append(r.collectors, c)
	}
	// Sort for deterministic iteration order (by type name then by pointer).
	sort.Slice(r.collectors, func(i, j int) bool {
		return r.collectors[i].String() < r.collectors[j].String()
	})
}

// ErrNilCollector is returned when trying to register a nil collector.
var ErrNilCollector = &errNilCollector{}

type errNilCollector struct{}

func (e *errNilCollector) Error() string {
	return "collector is nil"
}

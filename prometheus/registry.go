package prometheus

import (
	"sync"
)

type Registry struct {
	mtx        sync.RWMutex
	collectors map[string]Collector
}

func (r *Registry) Register(name string, c Collector) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.collectors[name] = c
}

func (r *Registry) Unregister(name string) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	delete(r.collectors, name)
}

func (r *Registry) Gather() []Metric {
	r.mtx.RLock()
	snapshot := make([]Collector, 0, len(r.collectors))
	for _, c := range r.collectors {
		snapshot = append(snapshot, c)
	}
	r.mtx.RUnlock()

	var metrics []Metric
	for _, c := range snapshot {
		metrics = append(metrics, c.Collect()...)
	}
	return metrics
}
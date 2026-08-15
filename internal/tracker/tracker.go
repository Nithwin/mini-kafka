package tracker

import "sync"

type Tracker struct {
	mu   sync.Mutex
	jobs map[int]int
}

func New() *Tracker {
	return &Tracker{
		jobs: make(map[int]int),
	}
}

func (t *Tracker) Add(jobId int, workerId int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.jobs[jobId] = workerId
}

func (t *Tracker) Remove(jobId int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.jobs, jobId)
}

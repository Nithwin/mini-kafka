package tracker

import (
	"mini-kafka/internal/message"
	"sync"
)

type JobInfo struct {
	Message  message.Message
	WorkerId int
}

type Tracker struct {
	mu   sync.Mutex
	jobs map[int]JobInfo
}

func New() *Tracker {
	return &Tracker{
		jobs: make(map[int]JobInfo),
	}
}

func (t *Tracker) Add(msg message.Message, workerId int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.jobs[msg.Id] = JobInfo{
		Message:  msg,
		WorkerId: workerId,
	}
}

// Remove - Removes the Worker and Job from the Tracker
func (t *Tracker) Remove(jobId int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.jobs, jobId)
}

func (t *Tracker) GetJobByWorkerId(workerId int) (JobInfo, bool) {
	for _, job := range t.jobs {
		if job.WorkerId == workerId {
			return job, true
		}
	}
	return JobInfo{}, false
}

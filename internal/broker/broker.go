package broker

import (
	"encoding/json"
	"fmt"
	"mini-kafka/internal/message"
	"mini-kafka/internal/queue"
	"mini-kafka/internal/tracker"
	"net"
	"sync"
)

type Worker struct {
	Id   int
	Conn net.Conn
}

type Broker struct {
	mu               sync.Mutex
	tracker          *tracker.Tracker
	queue            *queue.Queue
	nextWorker       int
	workers          map[int]*Worker
	availableWorkers map[int]*Worker
	completedJobs    int
}

func New() *Broker {
	return &Broker{
		mu:               sync.Mutex{},
		tracker:          tracker.New(),
		queue:            queue.New(),
		nextWorker:       1,
		workers:          make(map[int]*Worker),
		availableWorkers: make(map[int]*Worker),
		completedJobs:    0,
	}
}

func (b *Broker) RegisterWorker() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	id := b.nextWorker
	b.nextWorker++

	return id
}

func (b *Broker) AddWorker(id int, worker *Worker) {
	b.workers[id] = worker
}

func (b *Broker) WorkerReady(id int) {
	b.mu.Lock()

	worker, ok := b.workers[id]

	if !ok {
		b.mu.Unlock()
		return
	}

	b.availableWorkers[id] = worker
	fmt.Println("Worker", id, "is available")
	b.mu.Unlock()
	b.AssignJobs()
}

func (b *Broker) RemoveAvailableWorker(id int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.availableWorkers, id)
}

func (b *Broker) AssignJobs() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for len(b.availableWorkers) > 0 && len(b.queue.Jobs()) > 0 {
		var worker *Worker

		for id, w := range b.availableWorkers {
			worker = w
			delete(b.availableWorkers, id)
			msg := <-b.queue.Jobs()

			b.tracker.Add(msg, id)

			err := json.NewEncoder(worker.Conn).Encode(message.WorkerMessage{
				Type:     message.Job,
				WorkerId: id,
				Message:  msg,
			})

			if err != nil {
				fmt.Println("Failed to sent job")
			}
			break
		}
	}
}

func (b *Broker) AddJob(msg message.Message) {
	b.queue.Push(msg)
	b.AssignJobs()
}

func (b *Broker) JobCompleted(jobID int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.tracker.Remove(jobID)
	b.completedJobs++

	fmt.Println("Job completed:", jobID)
	fmt.Println("Total completed:", b.completedJobs)
}

// WorkerDisconnected - When the worker is disconnected this Functions remove the worker & job from tracker
func (b *Broker) WorkerDisconnected(workerId int) {
	b.mu.Lock()
	// Removing Worker from availableWorkers
	delete(b.availableWorkers, workerId)

	// Removing from workers
	delete(b.workers, workerId)
	b.mu.Unlock()

	job, ok := b.tracker.GetJobByWorkerId(workerId)
	if !ok {
		fmt.Println("No Jobs were found by workerId")
		return
	}

	// Removing from the tracker
	b.tracker.Remove(job.Message.Id)

	fmt.Println("Re-adding to Queue!")
	// Pushing again to the queue
	b.AddJob(job.Message)
}

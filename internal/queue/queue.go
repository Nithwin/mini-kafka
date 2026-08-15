package queue

import "mini-kafka/internal/message"

type Queue struct {
	jobs chan message.Message
}

func New() *Queue {
	return &Queue{
		jobs: make(chan message.Message, 100),
	}
}

func (q *Queue) Push(msg message.Message) {
	q.jobs <- msg
}

func (q *Queue) Jobs() <-chan message.Message {
	return q.jobs
}

func (q *Queue) Close() {
	close(q.jobs)
}

package main

import (
	"fmt"
	"mini-kafka/internal/message"
	"mini-kafka/internal/queue"
	"mini-kafka/internal/worker"
	"sync"
)

func main() {
	q := queue.Queue{}

	for i := 1; i <= 10; i++ {
		q.Push(message.Message{
			Id:   i,
			Data: fmt.Sprintf("Job %d", i),
		})
	}

	var wg sync.WaitGroup

	for i := 1; i <= 3; i++ {
		wg.Add(1)

		go func(Id int) {
			defer wg.Done()
			worker.Start(i, &q)
		}(i)

	}

	wg.Wait()

	fmt.Println("All Jobs are Completed!")
}

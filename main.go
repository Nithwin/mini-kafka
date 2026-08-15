package main

import (
	"fmt"
	"mini-kafka/internal/message"
	"mini-kafka/internal/queue"
	"mini-kafka/internal/worker"
	"sync"
)

func main() {
	q := queue.New()

	for i := 1; i <= 5; i++ {
		q.Push(message.Message{
			Id:   i,
			Data: fmt.Sprintf("Job %d", i),
		})
	}

	var wg sync.WaitGroup

	for i := 1; i <= 2; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for len(q.Jobs()) > 0 {
				select {
				case msg := <-q.Jobs():
					fmt.Printf("[Local Worker %d] ", workerID)
					worker.Start(msg)
				default:
					return
				}
			}
		}(i)
	}

	wg.Wait()

	fmt.Println("All local jobs completed! For distributed mode, launch cmd/server, cmd/worker, and cmd/client.")
}

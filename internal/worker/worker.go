package worker

import (
	"fmt"
	"mini-kafka/internal/message"
	"time"
)

func Start(Id int, jobs <-chan message.Message) {
	for {
		msg, ok := <-jobs
		if !ok {
			break
		}

		fmt.Println("Starting the ", msg.Data)

		time.Sleep(2 * time.Second)

		fmt.Println("Completed the ", msg.Data)
	}
}

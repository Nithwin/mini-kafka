package worker

import (
	"fmt"
	"mini-kafka/internal/message"
	"time"
)

func Start(msg message.Message) {
	fmt.Println("Starting the ", msg.Data)

	time.Sleep(2 * time.Second)

	fmt.Println("Completed the ", msg.Data)
}

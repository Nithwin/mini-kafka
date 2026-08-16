package main

import (
	"encoding/json"
	"fmt"
	"mini-kafka/internal/message"
	"mini-kafka/internal/worker"
	"net"
)

func main() {
	crashed := false
	// Listening to the Server's Worker Port
	conn, err := net.Dial("tcp", "localhost:9001")
	if err != nil {
		panic(err)
	}

	defer conn.Close()

	fmt.Println("Connected to server!")

	// After Connection established we Register our worker to the server
	// and get the new WorkerId
	err = json.NewEncoder(conn).Encode(message.WorkerMessage{
		Type: message.Register,
	})

	if err != nil {
		panic(err)
	}

	fmt.Println("Request Sent")

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	var response message.WorkerMessage

	err = decoder.Decode(&response)
	if err != nil {
		panic(err)
	}
	workerId := response.WorkerId
	fmt.Println("Worker id acquired id=", workerId)

	err = encoder.Encode(message.WorkerMessage{
		Type:     message.Ready,
		WorkerId: workerId,
	})

	if err != nil {
		panic(err)
	}
	fmt.Println("Worker", response.WorkerId, "is ready")

	for {
		var msg message.WorkerMessage

		err := decoder.Decode(&msg)

		if err != nil {
			return
		}

		if msg.Type != message.Job {
			continue
		}

		if workerId == 2 && !crashed {
			crashed = true
			fmt.Println("Worker Crashed!...")
			return
		}

		worker.Start(msg.Message)

		err = encoder.Encode(message.WorkerMessage{
			Type:     message.Completed,
			WorkerId: workerId,
			Message:  msg.Message,
		})

		if err != nil {
			return
		}

		err = encoder.Encode(message.WorkerMessage{
			Type:     message.Ready,
			WorkerId: workerId,
		})

		if err != nil {
			panic(err)
		}
		fmt.Println("Worker", response.WorkerId, "is ready again")

	}

}

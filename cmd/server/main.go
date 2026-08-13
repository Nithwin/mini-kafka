package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"mini-kafka/internal/message"
	"mini-kafka/internal/queue"
	"mini-kafka/internal/worker"
	"net"
	"sync"
)

func handleConnection(conn net.Conn, q *queue.Queue) {
	defer conn.Close()

	fmt.Println("Client Connected!")

	reader := bufio.NewReader(conn)
	decoder := json.NewDecoder(reader)
	for {
		var msg message.Message

		err := decoder.Decode(&msg)
		if err != nil {
			break
		}

		fmt.Println("Received: ", msg.Id, msg.Data)

		q.Push(msg)
	}
}

func main() {
	listener, err := net.Listen("tcp", ":9000")
	if err != nil {
		panic(err)
	}

	defer listener.Close()

	fmt.Println("Server is listening on port 9000")

	q := queue.New()

	var wg sync.WaitGroup

	for i := 1; i <= 3; i++ {
		wg.Add(1)

		go func(Id int) {
			wg.Done()
			worker.Start(i, q.Jobs())
		}(i)

	}
	for {
		conn, err := listener.Accept()

		if err != nil {
			continue
		}

		go handleConnection(conn, q)
	}
}

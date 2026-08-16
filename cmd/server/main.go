package main

import (
	"encoding/json"
	"fmt"
	"mini-kafka/internal/broker"
	"mini-kafka/internal/message"
	"net"
)

func handleClient(conn net.Conn, b *broker.Broker) {
	defer conn.Close()

	decoder := json.NewDecoder(conn)

	for {
		var msg message.Message

		err := decoder.Decode(&msg)
		if err != nil {
			return
		}

		fmt.Println("Received:", msg.Id, msg.Data)

		b.AddJob(msg)
	}
}

func handleWorker(conn net.Conn, b *broker.Broker) {
	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	var msg message.WorkerMessage
	err := decoder.Decode(&msg)
	if err != nil {
		return
	}

	if msg.Type != message.Register {
		return
	}

	id := b.RegisterWorker()

	b.AddWorker(id, &broker.Worker{
		Id:   id,
		Conn: conn,
	})

	fmt.Println("Worker Registered: id=", id)

	err = encoder.Encode(message.WorkerMessage{
		Type:     message.Register,
		WorkerId: id,
	})
	if err != nil {
		panic(err)
	}

	for {
		var workerMsg message.WorkerMessage

		err := decoder.Decode(&workerMsg)

		if err != nil {

			fmt.Println("Worker ", id, " Disconnected!")
			b.WorkerDisconnected(id)
			return
		}

		if workerMsg.Type == message.Ready {
			b.WorkerReady(workerMsg.WorkerId)
		}
		if workerMsg.Type == message.Completed {
			b.JobCompleted(workerMsg.Message.Id)
		}
	}
}

func main() {
	listener, err := net.Listen("tcp", ":9000")
	if err != nil {
		panic(err)
	}

	defer listener.Close()

	fmt.Println("Server is listening on port 9000")

	b := broker.New()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				continue
			}

			go handleClient(conn, b)
		}
	}()

	workerListener, err := net.Listen("tcp", ":9001")
	if err != nil {
		panic(err)
	}

	fmt.Println("Worker server listening on 9001")

	for {
		conn, err := workerListener.Accept()
		if err != nil {
			continue
		}
		go handleWorker(conn, b)
	}

}

package main

import (
	"encoding/json"
	"fmt"
	"mini-kafka/internal/message"
	"net"
)

func main() {
	conn, err := net.Dial("tcp", ":9000")

	if err != nil {
		panic(err)
	}

	defer conn.Close()

	fmt.Println("Server Connected!")

	encoder := json.NewEncoder(conn)
	for i := 1; i <= 10; i++ {
		msg := message.Message{
			Id:   i,
			Data: fmt.Sprintf("Job %d", i),
		}
		err = encoder.Encode(msg)
		if err != nil {
			panic(err)
		}
		fmt.Println("Sent: ", msg.Data)
	}

}

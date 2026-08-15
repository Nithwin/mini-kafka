package message

type Message struct {
	Id   int
	Data string
}

type MessageType string

const (
	Register  MessageType = "register"
	Ready     MessageType = "ready"
	Job       MessageType = "job"
	Completed MessageType = "completed"
)

type WorkerMessage struct {
	Type     MessageType `json:"type"`
	WorkerId int         `json:"worker_id"`
	Message  Message     `json:"message"`
}

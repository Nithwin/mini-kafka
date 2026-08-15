# Mini Kafka 🚀

[![Go Version](https://img.shields.io/badge/Go-1.18%2B-00ADD8?style=flat&logo=go)](https://golang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A lightweight, distributed TCP message queue and task broker system built in Go. **Mini Kafka** implements a decoupled producer-broker-worker architecture over TCP sockets with dynamic worker registration, readiness state management, and in-flight job tracking.

---

## 🏗️ Architecture

Mini Kafka operates with three primary roles communicating via custom TCP JSON protocols:

```
                  +-------------------+
                  | Client (Producer) |
                  +---------+---------+
                            |  TCP :9000 (Submit Jobs)
                            v
                  +-------------------+
                  |   Broker Server   |
                  |  (Queue & Tracker)|
                  +----+---------+----+
                       |         ^
       TCP :9001       |         |  Worker Registration,
       (Assign Job)    v         |  Status & Completions
               +-------+---------+-------+
               |                         |
     +---------+---------+     +---------+---------+
     |   Worker Node 1   |     |   Worker Node 2   |
     +-------------------+     +-------------------+
```

### Components

* **Broker (`cmd/server`)**:
  * **Port 9000**: Accepts incoming connection streams from producers/clients and pushes jobs into the internal queue.
  * **Port 9001**: Listens for worker nodes, manages worker registration, monitors worker availability (`ready` / `busy`), dispatches jobs dynamically, and tracks completions.
* **Worker (`cmd/worker`)**: Distributed worker processes that connect to the broker on port 9001, register themselves, announce readiness, execute assigned jobs, and report completion back to the broker.
* **Client (`cmd/client`)**: Producer client that dials port 9000 to publish JSON-encoded job messages to the broker.
* **Internal Core (`internal/`)**:
  * `internal/broker`: Central coordinator managing worker pools, worker registration, and job dispatch loops.
  * `internal/queue`: Thread-safe, channel-backed message queue with buffered concurrency controls.
  * `internal/tracker`: In-flight job tracking mapping active job IDs to specific worker nodes.
  * `internal/message`: Wire message structures and protocol constants (`register`, `ready`, `job`, `completed`).
  * `internal/worker`: Task execution logic.

---

## 📁 Repository Structure

```
mini-kafka/
├── cmd/
│   ├── client/       # Producer client entry point
│   │   └── main.go
│   ├── server/       # Central Broker server entry point (TCP :9000 & :9001)
│   │   └── main.go
│   └── worker/       # Distributed worker process entry point
│       └── main.go
├── internal/
│   ├── broker/       # Broker state machine & job assignment orchestrator
│   ├── message/      # JSON wire protocol and message definitions
│   ├── queue/        # Thread-safe message queue wrapper
│   ├── tracker/      # In-flight job-to-worker tracking registry
│   └── worker/       # Task handler logic
├── main.go           # Standalone local demo execution script
├── workflow-design.xopp # Workflow diagram file
├── go.mod            # Go module file
├── LICENSE           # MIT License
└── README.md         # Project documentation
```

---

## 🚀 Getting Started

### Prerequisites

* [Go 1.18+](https://go.dev/dl/) installed on your system.

### Running Distributed Mode

Open separate terminal windows to simulate the distributed cluster:

#### 1. Start the Broker Server
The broker starts TCP listeners on `:9000` (clients) and `:9001` (workers):
```bash
go run cmd/server/main.go
```

#### 2. Start Worker Node(s)
You can spawn multiple worker instances in separate terminals to handle jobs concurrently:
```bash
# Terminal 2 - Worker Node 1
go run cmd/worker/main.go

# Terminal 3 - Worker Node 2
go run cmd/worker/main.go
```

#### 3. Send Messages via Client / Producer
The client sends job batches over TCP to port `:9000`:
```bash
# Terminal 4 - Client Producer
go run cmd/client/main.go
```

### Running Standalone Local Mode

To test in-memory queue processing without network connections:
```bash
go run main.go
```

---

## 📡 Protocol & Wire Format

Communication occurs over TCP using JSON-serialized frames:

### 1. Job Payload (Client to Broker)
```json
{
  "Id": 1,
  "Data": "Job 1"
}
```

### 2. Worker Protocol Messages (Broker <-> Worker)
```json
{
  "type": "register | ready | job | completed",
  "worker_id": 1,
  "message": {
    "Id": 1,
    "Data": "Job 1"
  }
}
```

---

## ⚡ Features

- [x] **Decoupled Architecture**: Separate TCP interfaces for job submission and worker management.
- [x] **Dynamic Worker Registration**: Workers automatically register and receive unique IDs.
- [x] **State-driven Scheduling**: Jobs are dispatched only to workers in the `ready` state.
- [x] **In-flight Tracking**: Real-time tracking of active jobs assigned to specific workers.
- [x] **Concurrent Processing**: Supports scaling horizontally by running multiple worker processes.

---

## 🛡️ License

This project is licensed under the [MIT License](LICENSE).

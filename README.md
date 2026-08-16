# Mini Kafka 🚀

![Mini Kafka Header Banner](assets/mini_kafka_banner.png)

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
├── assets/           # Repository graphics and architecture visual artifacts
│   └── mini_kafka_banner.png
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

## 🧪 Fault Tolerance & Crash Simulation

### Case 1: Worker Crash & Permanent Job Loss (Unchecked In-Flight Jobs)

In this initial simulation scenario, 3 worker nodes are registered with the broker, and 10 jobs are dispatched. During processing, **Worker 2** crashes after starting **Job 2** without notifying the broker of completion.

#### Worker Output Log (`cmd/worker`):
```text
shadow@fedora:~/Desktop/mini-kafka$ go run ./cmd/worker/
Connected to server!
Request Sent
Worker id acquired id= 2
Worker 2 is ready
Starting the  Job 2
Completed the  Job 2
Worker Crashed!...
```

#### Broker Server Output Log (`cmd/server`):
```text
shadow@fedora:~/Desktop/mini-kafka$ go run ./cmd/server/
Server is listening on port 9000
Worker server listening on 9001
Worker Registered: id= 1
Worker 1 is available
Worker Registered: id= 2
Worker 2 is available
Worker Registered: id= 3
Worker 3 is available
Received: 1 Job 1
Received: 2 Job 2
Received: 3 Job 3
Received: 4 Job 4
Received: 5 Job 5
Received: 6 Job 6
Received: 7 Job 7
Received: 8 Job 8
Received: 9 Job 9
Received: 10 Job 10
Job completed: 1
Total completed: 1
Worker 1 is available
Job completed: 3
Total completed: 2
Worker 3 is available
Job completed: 4
Total completed: 3
Worker 1 is available
Job completed: 5
Total completed: 4
Worker 3 is available
Job completed: 6
Total completed: 5
Worker 1 is available
Job completed: 7
Total completed: 6
Worker 3 is available
Job completed: 8
Total completed: 7
Worker 1 is available
Job completed: 9
Total completed: 8
Worker 3 is available
Job completed: 10
Total completed: 9
Worker 1 is available
```

#### Impact & Analysis (Before Fix):
* **Total Jobs Submitted**: `10`
* **Total Jobs Completed**: `9` (Jobs 1, 3, 4, 5, 6, 7, 8, 9, 10)
* **Lost Job**: **Job 2**
* **Root Cause**: When Worker 2 crashed, Job 2 remained in an unacknowledged / in-flight state. Without connection failure detection or re-queueing mechanisms, Job 2 was lost permanently.

---

### Case 2: Automatic Job Re-queueing & Recovery (Fixed Implementation)

With worker connection tracking enabled, the broker actively monitors TCP disconnect events. When **Worker 2** crashes after starting **Job 2**, the broker intercepts the TCP disconnect signal, logs `Worker 2 Disconnected!`, and triggers `Re-adding to Queue!`. **Job 2** is safely pushed back into the central broker queue and automatically dispatched to an available active worker (**Worker 3**).

#### Worker Output Log (`cmd/worker`):
```text
shadow@fedora:~/Desktop/mini-kafka$ go run ./cmd/worker/
Connected to server!
Request Sent
Worker id acquired id= 2
Worker 2 is ready
Worker Crashed!...
```

#### Broker Server Output Log (`cmd/server`):
```text
shadow@fedora:~/Desktop/mini-kafka$ go run ./cmd/server/
Server is listening on port 9000
Worker server listening on 9001
Worker Registered: id= 1
Worker 1 is available
Worker Registered: id= 2
Worker 2 is available
Worker Registered: id= 3
Worker 3 is available
Received: 1 Job 1
Received: 2 Job 2
Worker  2  Disconnected!
Re-adding to Queue!
Received: 3 Job 3
Received: 4 Job 4
Received: 5 Job 5
Job completed: 1
Total completed: 1
Worker 1 is available
Received: 6 Job 6
Job completed: 2
Total completed: 2
Worker 3 is available
Received: 7 Job 7
Received: 8 Job 8
Received: 9 Job 9
Received: 10 Job 10
Job completed: 3
Total completed: 3
Worker 1 is available
Job completed: 4
Total completed: 4
Worker 3 is available
Job completed: 5
Total completed: 5
Worker 1 is available
Job completed: 6
Total completed: 6
Worker 3 is available
Job completed: 7
Total completed: 7
Worker 1 is available
Job completed: 8
Total completed: 8
Worker 3 is available
Job completed: 9
Total completed: 9
Worker 1 is available
Job completed: 10
Total completed: 10
Worker 3 is available
```

#### Impact & Analysis (After Fix):
* **Total Jobs Submitted**: `10`
* **Total Jobs Completed**: `10` (Jobs 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
* **Recovered Job**: **Job 2** (Successfully re-enqueued and completed by Worker 3)
* **Key Mechanism**: TCP connection state tracking & atomic tracker lookup on worker disconnect.

---

### 📊 Comparison & Recovery Matrix

| Metric / Behavior | Initial Simulation (Without Disconnect Handling) | Fixed Implementation (With Automatic Re-queueing) |
| :--- | :--- | :--- |
| **Worker 2 Status** | Crashes on Job 2 execution | Crashes on Job 2 execution |
| **Broker Detection** | ❌ None (Job stuck in-flight) | ✅ Caught TCP Disconnect (`Worker 2 Disconnected!`) |
| **Recovery Strategy** | ❌ None (Job lost forever) | ✅ Re-enqueued (`Re-adding to Queue!`) to central queue |
| **Job 2 Final Status** | ❌ **Lost permanently** | ✅ **Completed successfully** (by Worker 3) |
| **Total Completed Jobs** | `9 / 10` (10% Data Loss) | **`10 / 10` (100% Zero Data Loss)** |
| **System Resilience** | Fragile / Manual intervention required | **Self-Healing & Fault-Tolerant** |

---

## 🛡️ License

This project is licensed under the [MIT License](LICENSE).


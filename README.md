# Event Budget Calculator · SIS Checkpoint 3

A Go service that estimates event revenue, costs, profit or loss, and the number of tickets needed to break even. All amounts are whole KZT. Checkpoint 3 adds an HTTP API, cancellable processing, and coordinated shutdown to the existing in-memory task service and bounded worker pool.

## Build and run

Use Go 1.22 or newer. The application uses only the Go standard library.

```sh
go build -o event-budget-calculator .
./event-budget-calculator
```

For development, run `go run .`. The default address is `127.0.0.1:8080`. Change it with `go run . -addr 127.0.0.1:8081`.

## HTTP API

### POST /tasks

Submit a new event budget. Send one JSON object with an event name and nonnegative integer values. The task is queued asynchronously.

```sh
curl -i http://127.0.0.1:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"event_name":"Student Party","guests":100,"ticket_price":5000,"fixed_costs":200000,"cost_per_guest":1000}'
```

Example HTTP `202 Accepted` response, with header `Location: /tasks/1`:

```json
{"id":1,"status":"Queued"}
```

The response is a snapshot taken at acceptance. A worker may advance the task before the client sends its next request.

### GET /tasks/{id}

```sh
curl -i http://127.0.0.1:8080/tasks/1
```

Example HTTP `200 OK` response after the task completes:

```json
{
  "id": 1,
  "status": "Completed",
  "result": {
    "revenue": 500000,
    "total_costs": 300000,
    "profit": 200000,
    "break_even_tickets": 50,
    "break_even_possible": true
  }
}
```

Use the same GET endpoint to check again if a task is queued or processing. The result is included only for a completed task. If processing fails, the response includes `last_error` and a `Pending` status. The service API can explicitly resubmit a pending task while the pool is running. The HTTP API creates a new task for each accepted POST.

| Status | Meaning |
| --- | --- |
| `400 Bad Request` | Malformed JSON, unknown fields, invalid budget, or invalid task ID |
| `404 Not Found` | The task ID does not exist |
| `405 Method Not Allowed` | Unsupported method for a registered path |
| `408 Request Timeout` | Submission context expired or was canceled before acceptance, if a response can still be delivered |
| `413 Content Too Large` | Request body exceeds 16 KiB |
| `503 Service Unavailable` | Queue full or pool unavailable |

Endpoint errors contain a JSON `error` message. A rejected POST creates no stored task. For example, a full queue responds with `{"error":"task queue is full"}`. A client can retry the POST when space becomes available.

## Worker pool and task lifecycle

The HTTP handler validates the input and uses `CreateAndSubmit` to assign an ID, enqueue it and store the accepted task under the same write lock. Two worker goroutines share a buffered channel with three waiting slots. Each worker reads a task ID, marks the task `Processing`, calculates outside the lock, and takes the lock again to store the outcome. The mutex also protects concurrent reads and prevents sends racing with channel closure. Task data is stored in memory for the life of the process.

The service retains the earlier `Create`, `Get`, `Submit` and synchronous `Process` methods. With the earlier `Create` and `Submit` workflow, a full queue keeps the existing task `Pending`. The HTTP handler uses the atomic operation so it can report a rejected request without leaving a task behind. Neither HTTP endpoint calls `Process`.

## Cancellation and deadlines

- HTTP submission checks the request context and a two-second admission deadline before committing the task to the queue. The HTTP server also bounds request reads with its read timeout.
- After acceptance, work belongs to the service. A client disconnect or the end of the request does not cancel the accepted task.
- Each calculation receives its own five-second deadline from when it starts. Processors cooperate with cancellation by returning when their context ends. The service checks the context before storing success. An interrupted calculation returns the task to `Pending` with an error and without a result.
- No separate goroutine is spawned per calculation to enforce its timeout.

## Graceful shutdown

Press Ctrl+C or send SIGTERM. The service first stops accepting new work and closes the queue under the same lock used for submissions. The HTTP server stops taking new connections and waits for active requests while the workers drain accepted tasks. Each worker exits after the queue is drained. The application waits for the HTTP serving loop and tracks workers and active synchronous calls.

The two components share a ten-second shutdown deadline. On timeout, the application closes remaining HTTP connections, cancels the worker context if work is still active, and logs the shutdown error with a nonzero exit status. Accepted tasks may remain unfinished when the deadline expires.

## Tests

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

`gofmt -l .` should print nothing. The race detector requires CGO and a supported C toolchain. Previous checkpoint tests cover budget calculations, input validation, and the worker pool. Integration tests cover HTTP validation and responses, asynchronous execution, concurrent clients, full queues, request cancellation, calculation timeout, and graceful and timed-out shutdown. Channel barriers coordinate concurrent test scenarios.

To demonstrate a full queue with both workers occupied:

```sh
go test -v -run '^TestHTTPAsyncAndQueueFull$' .
```

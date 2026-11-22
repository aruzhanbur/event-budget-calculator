# Event Budget Calculator · SIS Checkpoint 2

A Go application that estimates an event's revenue, total costs, profit or loss, and break-even ticket count. All amounts are whole KZT. The Checkpoint 1 budget formulas, validation, unique task IDs, and in-memory task storage are used in Checkpoint 2.

## Run

Use Go 1.27 or newer, as specified by the existing module. The race detector also needs CGO enabled and a supported C compiler.

```sh
go run .
gofmt -l .
go vet ./...
go build ./...
go test ./...
go test -race ./...
```

The demo submits two budgets. Student Party earns 500,000 KZT in revenue, costs 300,000 KZT, and makes 200,000 KZT in profit. It needs 50 tickets to break even. Small Concert earns 150,000 KZT, costs 250,000 KZT, and loses 100,000 KZT. It needs 100 tickets to break even. The demo prints results by submitted ID after shutdown. Workers may finish in either order.

## Create and submit a task

1. Construct a service with `NewTaskService()` and call `Start(2, 3)` to start two workers with a queue that can hold three waiting task IDs. The first argument controls worker count and must be at least two. The capacity must be positive.
2. Call `Create(input)` to validate and store a new task as `Pending`. Its ID identifies the budget and its result.
3. Call `Submit(task.ID)` to enqueue an existing task. A successful call acknowledges acceptance. Use `Get(task.ID)` any time to read a snapshot.
4. Call `Shutdown()` when finished submitting. All accepted tasks finish before it returns. Read the final results with `Get`.

A full queue returns `ErrQueueFull` immediately. The task stays `Pending` and can be submitted again when space is available. A missing task returns `ErrNotFound` while the pool is accepting submissions. Submission before startup returns `ErrPoolNotStarted`. Once shutdown begins, submission returns `ErrPoolStopped`.

## Task lifecycle

| State | Meaning |
| --- | --- |
| `Pending` | The task can be submitted. |
| `Queued` | The task was accepted and is awaiting a worker. |
| `Processing` | A worker is calculating the task's budget. |
| `Completed` | The result is stored and the task cannot be submitted again. |

The asynchronous path progresses from `Pending` to `Queued`, then `Processing`, then `Completed`. Only `Pending` tasks are eligible for submission. A calculation error returns the task to `Pending` with a message in `LastError`. Another accepted attempt clears `LastError`. The synchronous `Process` method is retained for Checkpoint 1 callers and tests. It claims a pending task directly and shares the calculation and result storage code. The demo uses the worker pool through `Submit`.

## Workers, shared state, and shutdown

A buffered `chan int` stores task IDs. Each worker loops over that same channel, performs one calculation at a time, and returns to the channel for another task. Queue capacity counts waiting tasks. A worker takes an ID out of the channel when it receives it.

An `RWMutex` protects the map, next ID, queue lifecycle, and task transitions. `Get` takes a read lock and returns a copy of the task. `Create`, `Submit`, and worker updates take the write lock. `Submit` checks the status, sends the ID with a nonblocking `select`, and marks the task `Queued` inside the same critical section. A worker takes that lock before marking the task `Processing`. This prevents duplicate submission and stops the worker from updating the task before the queued state is recorded. Calculations run outside the lock, so workers can overlap and callers can still retrieve tasks.

`Shutdown` acquires the same write lock as `Submit`, marks the service stopped, and closes the channel once. The workers continue consuming its buffered IDs and exit when the channel is empty. Shutdown releases the lock before waiting on the `WaitGroup` so workers can store results and call `Done`. The group also tracks any synchronous calculation accepted before shutdown. Repeated calls to `Shutdown` are safe.

## Tests

`budget_test.go` contains the original Checkpoint 1 tests. `pool_test.go` verifies pool startup, asynchronous submission, overlapping work, bounded capacity, state transitions, results, duplicate and invalid submissions, concurrent map access, and orderly shutdown. The overlap test uses channels to hold two calculations open at once. The timeouts only bound how long a failed check may wait.

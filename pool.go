package main

import (
	"context"
	"errors"
)

var (
	ErrQueueFull      = errors.New("task queue is full")
	ErrPoolStopped    = errors.New("processing has stopped")
	ErrPoolNotStarted = errors.New("worker pool has not started")
	ErrPoolStarted    = errors.New("worker pool already started")
)

// Start launches a fixed set of workers. Set up the processor before calling Start.
func (service *TaskService) Start(workers, capacity int) error {
	if workers < 2 || capacity < 1 {
		return errors.New("worker pool needs at least two workers and a positive queue capacity")
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopped {
		return ErrPoolStopped
	}
	if service.queue != nil {
		return ErrPoolStarted
	}
	queue := make(chan int, capacity)
	service.queue = queue
	service.active.Add(workers)
	for i := 0; i < workers; i++ {
		go service.work(queue)
	}
	return nil
}

func (service *TaskService) Submit(id int) error {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopped {
		return ErrPoolStopped
	}
	if service.queue == nil {
		return ErrPoolNotStarted
	}
	task, err := service.pending(id)
	if err != nil {
		return err
	}
	_, err = service.enqueue(task)
	return err
}

// CreateAndSubmit atomically admits a new task. Rejected requests leave no stored task.
func (service *TaskService) CreateAndSubmit(ctx context.Context, input BudgetInput) (Task, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	if err := input.Validate(); err != nil {
		return Task{}, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	if service.stopped {
		return Task{}, ErrPoolStopped
	}
	if service.queue == nil {
		return Task{}, ErrPoolNotStarted
	}
	task, err := service.enqueue(Task{ID: service.nextID, Input: input, Status: Pending})
	if err == nil {
		service.nextID++
	}
	return task, err
}

// enqueue requires the write lock and an open queue.
func (service *TaskService) enqueue(task Task) (Task, error) {
	select {
	case service.queue <- task.ID:
		task.Status = Queued
		task.LastError = ""
		service.tasks[task.ID] = task
		return task, nil
	default:
		return Task{}, ErrQueueFull
	}
}

func (service *TaskService) work(queue <-chan int) {
	defer service.active.Done()
	for id := range queue {
		service.mu.Lock()
		// Submit sets Queued under the same lock before this worker can read it.
		task := service.begin(service.tasks[id])
		service.mu.Unlock()
		_, _ = service.calculate(task) // Get exposes failures through LastError.
	}
}

// Process preserves the synchronous Checkpoint 1 API.
func (service *TaskService) Process(id int) (Task, error) {
	service.mu.Lock()
	if service.stopped {
		service.mu.Unlock()
		return Task{}, ErrPoolStopped
	}
	task, err := service.pending(id)
	if err != nil {
		service.mu.Unlock()
		return Task{}, err
	}
	task = service.begin(task)
	service.active.Add(1)
	service.mu.Unlock()
	defer service.active.Done()
	return service.calculate(task)
}

// pending and begin require the caller to hold the write lock.
func (service *TaskService) pending(id int) (Task, error) {
	task, err := service.lookup(id)
	if err != nil {
		return Task{}, err
	}
	if task.Status != Pending {
		return Task{}, ErrInvalidState
	}
	return task, nil
}

func (service *TaskService) begin(task Task) Task {
	task.Status = Processing
	task.LastError = ""
	service.tasks[task.ID] = task
	return task
}

func (service *TaskService) calculate(task Task) (Task, error) {
	ctx, cancel := context.WithTimeout(service.workContext, service.taskTimeout)
	defer cancel()
	var result BudgetResult
	err := ctx.Err()
	if err == nil {
		result, err = service.processor.CalculateContext(ctx, task.Input)
	}
	service.mu.Lock()
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		task.Status = Pending
		task.LastError = err.Error()
	} else {
		task.Result = result
		task.Status = Completed
	}
	service.tasks[task.ID] = task
	service.mu.Unlock()
	if err != nil {
		return Task{}, err
	}
	return task, nil
}

// BeginShutdown closes admissions and starts draining. It can be called repeatedly.
func (service *TaskService) BeginShutdown() {
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.stopped {
		return
	}
	service.stopped = true
	if service.queue != nil {
		close(service.queue)
	}
	// Once stopped, no more active work can be added.
	go func() {
		service.active.Wait()
		service.cancelWork()
		close(service.drained)
	}()
}

// ShutdownContext drains accepted work until the deadline. On expiry it
// signals cancellation to running processors and any remaining queued tasks.
func (service *TaskService) ShutdownContext(ctx context.Context) error {
	service.BeginShutdown()
	select {
	case <-service.drained:
		return nil
	case <-ctx.Done():
		select {
		case <-service.drained:
			return nil
		default:
			service.cancelWork()
			return ctx.Err()
		}
	}
}

// Shutdown preserves the blocking Checkpoint 2 API.
func (service *TaskService) Shutdown() {
	_ = service.ShutdownContext(context.Background())
}

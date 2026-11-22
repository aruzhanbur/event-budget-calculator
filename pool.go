package main

import "errors"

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
	select {
	case service.queue <- id:
		task.Status = Queued
		task.LastError = ""
		service.tasks[id] = task
		return nil
	default:
		return ErrQueueFull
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
	result, err := service.processor.Calculate(task.Input)
	if err != nil {
		task.Status = Pending
		task.LastError = err.Error()
	} else {
		task.Result = result
		task.Status = Completed
	}
	service.mu.Lock()
	service.tasks[task.ID] = task
	service.mu.Unlock()
	if err != nil {
		return Task{}, err
	}
	return task, nil
}

// Shutdown closes submissions and waits for the workers to drain the queue.
func (service *TaskService) Shutdown() {
	service.mu.Lock()
	if !service.stopped {
		service.stopped = true
		if service.queue != nil {
			close(service.queue)
		}
	}
	service.mu.Unlock()
	service.active.Wait()
}

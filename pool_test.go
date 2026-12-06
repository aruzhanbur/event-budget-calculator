package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type gatedCalculator struct {
	entered chan<- string
	release <-chan struct{}
}

func (p gatedCalculator) CalculateContext(ctx context.Context, input BudgetInput) (BudgetResult, error) {
	select {
	case p.entered <- input.EventName:
	case <-ctx.Done():
		return BudgetResult{}, ctx.Err()
	}
	select {
	case <-p.release:
	case <-ctx.Done():
		return BudgetResult{}, ctx.Err()
	}
	return (BudgetCalculator{}).CalculateContext(ctx, input)
}

func checkSubmit(t *testing.T, service *TaskService, id int, want error) {
	t.Helper()
	if err := service.Submit(id); !errors.Is(err, want) {
		t.Fatalf("Submit(%d) = %v; want %v", id, err, want)
	}
}

func checkStatus(t *testing.T, service *TaskService, id int, want Status) Task {
	t.Helper()
	task, err := service.Get(id)
	if err != nil || task.Status != want {
		t.Fatalf("Get(%d) = %+v, %v; want %s", id, task, err, want)
	}
	return task
}

func TestWorkerOverlapAndQueueCapacity(t *testing.T) {
	service := NewTaskService()
	entered := make(chan string, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer service.Shutdown()
	defer unblock()
	service.processor = gatedCalculator{entered, release}

	inputs := []BudgetInput{
		sampleInput(),
		{"Concert", 50, 3000, 200000, 1000},
		{"Workshop", 20, 4000, 30000, 500},
		{"Fair", 10, 1000, 500, 100},
	}
	var tasks []Task
	for _, input := range inputs {
		task, err := service.Create(input)
		if err != nil {
			t.Fatal(err)
		}
		tasks = append(tasks, task)
	}
	checkSubmit(t, service, tasks[0].ID, ErrPoolNotStarted)
	if err := service.Start(1, 1); err == nil {
		t.Fatal("a one-worker pool must be rejected")
	}
	if err := service.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	if err := service.Start(2, 1); !errors.Is(err, ErrPoolStarted) {
		t.Fatalf("repeat Start = %v", err)
	}
	checkSubmit(t, service, 999, ErrNotFound)

	// Each Submit must return before its calculation is released.
	for _, task := range tasks[:2] {
		result := make(chan error, 1)
		go func(id int) { result <- service.Submit(id) }(task.ID)
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Submit did not return while calculation was blocked")
		}
		select {
		case name := <-entered:
			if name != task.Input.EventName {
				t.Fatalf("worker started %q; want %q", name, task.Input.EventName)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a worker did not start the calculation")
		}
	}
	for _, task := range tasks[:2] {
		checkStatus(t, service, task.ID, Processing)
		checkSubmit(t, service, task.ID, ErrInvalidState)
	}
	checkSubmit(t, service, tasks[2].ID, nil)
	checkStatus(t, service, tasks[2].ID, Queued)
	checkSubmit(t, service, tasks[2].ID, ErrInvalidState)
	checkSubmit(t, service, tasks[3].ID, ErrQueueFull)
	checkStatus(t, service, tasks[3].ID, Pending)

	stopped := make(chan struct{})
	go func() {
		service.Shutdown()
		close(stopped)
	}()
	unblock()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not finish on shutdown")
	}
	for _, task := range tasks[:3] {
		stored := checkStatus(t, service, task.ID, Completed)
		want, err := (BudgetCalculator{}).Calculate(task.Input)
		if err != nil || stored.Input != task.Input || stored.Result != want {
			t.Fatalf("task %d has result %+v; want %+v", task.ID, stored.Result, want)
		}
	}
	if len(entered) != 1 {
		t.Fatalf("expected exactly one additional calculation; got %d", len(entered))
	}
	checkSubmit(t, service, tasks[3].ID, ErrPoolStopped)
	checkStatus(t, service, tasks[3].ID, Pending)
}

func TestConcurrentTaskAccessAndShutdown(t *testing.T) {
	const count = 24
	service := NewTaskService()
	if err := service.Start(3, count); err != nil {
		t.Fatal(err)
	}
	defer service.Shutdown()

	type submission struct {
		task   Task
		seen   Task
		submit error
		err    error
	}
	results := make(chan submission, count)
	start := make(chan struct{})
	var callers sync.WaitGroup
	for i := 0; i < count; i++ {
		callers.Add(1)
		go func(guests int64) {
			defer callers.Done()
			<-start
			input := sampleInput()
			input.Guests = guests
			task, err := service.Create(input)
			if err != nil {
				results <- submission{err: err}
				return
			}
			submitErr := service.Submit(task.ID)
			seen, getErr := service.Get(task.ID)
			results <- submission{task, seen, submitErr, getErr}
		}(int64(i + 1))
	}
	// Guarantee at least one accepted job while the other callers race with Shutdown.
	first, err := service.Create(sampleInput())
	if err != nil {
		t.Fatal(err)
	}
	checkSubmit(t, service, first.ID, nil)
	callers.Add(1)
	go func() {
		defer callers.Done()
		<-start
		service.Shutdown()
	}()
	close(start)
	callers.Wait()
	close(results)

	checkStatus(t, service, first.ID, Completed)
	ids := map[int]bool{first.ID: true}
	for result := range results {
		task := result.task
		if result.err != nil || ids[task.ID] || result.seen.ID != task.ID || result.seen.Input != task.Input {
			t.Fatalf("inconsistent concurrent access: %+v", result)
		}
		ids[task.ID] = true
		switch {
		case result.submit == nil:
			stored := checkStatus(t, service, task.ID, Completed)
			want, _ := (BudgetCalculator{}).Calculate(task.Input)
			if stored.Result != want {
				t.Fatalf("task %d has result %+v; want %+v", task.ID, stored.Result, want)
			}
		case errors.Is(result.submit, ErrPoolStopped):
			checkStatus(t, service, task.ID, Pending)
		default:
			t.Fatalf("unexpected submission error: %v", result.submit)
		}
	}
}

type failingCalculator struct{}

func (failingCalculator) CalculateContext(context.Context, BudgetInput) (BudgetResult, error) {
	return BudgetResult{}, errors.New("calculation failed")
}

func TestAsyncFailureIsVisible(t *testing.T) {
	service := NewTaskService()
	service.processor = failingCalculator{}
	task, err := service.Create(sampleInput())
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	defer service.Shutdown()
	checkSubmit(t, service, task.ID, nil)
	service.Shutdown()
	stored := checkStatus(t, service, task.ID, Pending)
	if stored.LastError != "calculation failed" || stored.Result != (BudgetResult{}) {
		t.Fatalf("failed job must retain its error: %+v", stored)
	}
}

func TestCompletedTaskCannotBeSubmitted(t *testing.T) {
	service := NewTaskService()
	task, err := service.Create(sampleInput())
	if err != nil {
		t.Fatal(err)
	}
	completed, err := service.Process(task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(2, 1); err != nil {
		t.Fatal(err)
	}
	defer service.Shutdown()
	checkSubmit(t, service, task.ID, ErrInvalidState)
	if stored := checkStatus(t, service, task.ID, Completed); stored != completed {
		t.Fatal("rejected submission changed the completed task")
	}
}

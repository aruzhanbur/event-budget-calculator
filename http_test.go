package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const validBudget = `{"event_name":"Student Party","guests":100,"ticket_price":5000,"fixed_costs":200000,"cost_per_guest":1000}`

func requestTask(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(method, path, strings.NewReader(body)))
	return response
}

func requireTaskResponse(t *testing.T, response *httptest.ResponseRecorder, code int) taskResponse {
	t.Helper()
	if response.Code != code || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("HTTP %d with headers %v and body %q, want JSON with HTTP %d",
			response.Code, response.Header(), response.Body, code)
	}
	var task taskResponse
	if err := json.Unmarshal(response.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	return task
}

func requireHTTPError(t *testing.T, response *httptest.ResponseRecorder, code int, message string) {
	t.Helper()
	var body map[string]string
	if response.Code != code || json.Unmarshal(response.Body.Bytes(), &body) != nil ||
		!strings.Contains(body["error"], message) {
		t.Fatalf("HTTP %d %q, want HTTP %d with error containing %q", response.Code, response.Body, code, message)
	}
}

func startTestPool(t *testing.T, service *TaskService, capacity int) {
	t.Helper()
	if err := service.Start(2, capacity); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := service.ShutdownContext(ctx); err != nil {
			t.Errorf("test pool cleanup: %v", err)
		}
	})
}

func receive[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	select {
	case value := <-channel:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a test signal")
		var zero T
		return zero
	}
}

func TestHTTPAsyncAndQueueFull(t *testing.T) {
	service := NewTaskService()
	entered := make(chan string, 3)
	release := make(chan struct{})
	service.processor = gatedCalculator{entered, release}
	startTestPool(t, service, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	handler := newTaskHandler(service)

	for i := 1; i <= 2; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		request := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(validBudget)).WithContext(ctx)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		cancel() // The accepted job belongs to the pool now.
		task := requireTaskResponse(t, response, http.StatusAccepted)
		path := fmt.Sprintf("/tasks/%d", i)
		if task.ID != i || task.Status != Queued || task.Result != nil || response.Header().Get("Location") != path {
			t.Fatalf("unexpected accepted response: %+v", task)
		}
		receive(t, entered)
		current := requireTaskResponse(t, requestTask(handler, http.MethodGet, path, ""), http.StatusOK)
		if current.Status != Processing || current.Result != nil {
			t.Fatalf("unexpected in-progress response: %+v", current)
		}
	}
	third := requireTaskResponse(t, requestTask(handler, http.MethodPost, "/tasks", validBudget), http.StatusAccepted)
	if third.ID != 3 {
		t.Fatalf("third task ID = %d", third.ID)
	}
	queued := requireTaskResponse(t, requestTask(handler, http.MethodGet, "/tasks/3", ""), http.StatusOK)
	if queued.Status != Queued || queued.Result != nil {
		t.Fatalf("unexpected queued response: %+v", queued)
	}
	requireHTTPError(t, requestTask(handler, http.MethodPost, "/tasks", validBudget),
		http.StatusServiceUnavailable, "task queue is full")
	requireHTTPError(t, requestTask(handler, http.MethodGet, "/tasks/4", ""), http.StatusNotFound, "task not found")

	unblock()
	service.Shutdown()
	for i := 1; i <= 3; i++ {
		path := fmt.Sprintf("/tasks/%d", i)
		task := requireTaskResponse(t, requestTask(handler, http.MethodGet, path, ""), http.StatusOK)
		want := BudgetResult{Revenue: 500000, TotalCosts: 300000, Profit: 200000, BreakEvenTickets: 50, BreakEvenPossible: true}
		if task.ID != i || task.Status != Completed || task.Result == nil || *task.Result != want || task.LastError != "" {
			t.Fatalf("unexpected completed response: %+v", task)
		}
	}
}

func TestHTTPValidationAndMethods(t *testing.T) {
	service := NewTaskService()
	startTestPool(t, service, 2)
	handler := newTaskHandler(service)
	for _, tc := range []struct {
		name, body, message string
		code                int
	}{
		{"malformed", `{"event_name":`, "valid JSON", 400},
		{"trailing", validBudget + ` {}`, "valid JSON", 400},
		{"unknown field", `{"event_name":"Party","fee":2}`, "recognized fields", 400},
		{"null", "null", "JSON object", 400},
		{"empty name", `{"event_name":" "}`, "event name", 400},
		{"negative number", `{"event_name":"Party","guests":-1}`, "negative", 400},
		{"oversized", strings.Repeat(" ", 17<<10) + validBudget, "16 KiB", 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireHTTPError(t, requestTask(handler, http.MethodPost, "/tasks", tc.body), tc.code, tc.message)
		})
	}
	requireHTTPError(t, requestTask(handler, http.MethodGet, "/tasks/0", ""), 400, "positive integer")
	requireHTTPError(t, requestTask(handler, http.MethodGet, "/tasks/1", ""), 404, "task not found")
	if response := requestTask(handler, http.MethodPut, "/tasks", ""); response.Code != 405 {
		t.Fatalf("PUT /tasks returned %d, want 405", response.Code)
	}
}

func TestConcurrentHTTPRequests(t *testing.T) {
	const count = 24
	service := NewTaskService()
	startTestPool(t, service, count)
	server := httptest.NewServer(newTaskHandler(service))
	defer server.Close()
	client := &http.Client{Timeout: 2 * time.Second}

	start := make(chan struct{})
	results := make(chan taskResponse, count)
	failures := make(chan error, count)
	for i := 0; i < count; i++ {
		go func() {
			<-start
			response, err := client.Post(server.URL+"/tasks", "application/json", strings.NewReader(validBudget))
			if err != nil {
				failures <- err
				return
			}
			defer response.Body.Close()
			var task taskResponse
			if err := json.NewDecoder(response.Body).Decode(&task); err != nil || response.StatusCode != 202 || task.Status != Queued {
				failures <- fmt.Errorf("POST returned HTTP %d, task %+v, error %v", response.StatusCode, task, err)
				return
			}
			current, err := client.Get(server.URL + response.Header.Get("Location"))
			if err != nil {
				failures <- err
				return
			}
			defer current.Body.Close()
			var snapshot taskResponse
			if err := json.NewDecoder(current.Body).Decode(&snapshot); err != nil || current.StatusCode != 200 || snapshot.ID != task.ID {
				failures <- fmt.Errorf("GET returned HTTP %d, task %+v, error %v", current.StatusCode, snapshot, err)
				return
			}
			results <- task
		}()
	}
	close(start)
	seen := make(map[int]bool)
	timeout := time.After(4 * time.Second)
	for i := 0; i < count; i++ {
		select {
		case err := <-failures:
			t.Error(err)
		case task := <-results:
			if task.ID <= 0 || seen[task.ID] {
				t.Errorf("invalid or duplicate ID %d", task.ID)
			}
			seen[task.ID] = true
		case <-timeout:
			t.Fatal("concurrent requests did not finish")
		}
	}
	service.Shutdown()
	for id := range seen {
		checkStatus(t, service, id, Completed)
	}
}

func TestSubmissionContextCancellation(t *testing.T) {
	service := NewTaskService()
	startTestPool(t, service, 2)
	handler := newTaskHandler(service)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	for _, ctx := range []context.Context{canceled, expired} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(validBudget)).WithContext(ctx))
		requireHTTPError(t, response, http.StatusRequestTimeout, ctx.Err().Error())
	}
	requireHTTPError(t, requestTask(handler, http.MethodGet, "/tasks/1", ""), 404, "task not found")
}

func TestProcessingTimeout(t *testing.T) {
	service := NewTaskService()
	service.taskTimeout = 20 * time.Millisecond
	service.processor = gatedCalculator{make(chan string, 1), make(chan struct{})}
	startTestPool(t, service, 1)
	handler := newTaskHandler(service)
	task := requireTaskResponse(t, requestTask(handler, http.MethodPost, "/tasks", validBudget), 202)
	service.Shutdown()
	result := requireTaskResponse(t, requestTask(handler, http.MethodGet, fmt.Sprintf("/tasks/%d", task.ID), ""), 200)
	if result.Status != Pending || result.Result != nil || result.LastError != context.DeadlineExceeded.Error() {
		t.Fatalf("timed-out task has unexpected state: %+v", result)
	}
}

func TestGracefulHTTPShutdown(t *testing.T) {
	service := NewTaskService()
	entered := make(chan string, 2)
	release := make(chan struct{})
	service.processor = gatedCalculator{entered, release}
	startTestPool(t, service, 1)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	handler := newTaskHandler(service)
	server := &http.Server{Handler: handler}
	stopping := make(chan struct{})
	server.RegisterOnShutdown(func() { close(stopping) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- serve(ctx, listener, server, service) }()

	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Post("http://"+listener.Addr().String()+"/tasks", "application/json", strings.NewReader(validBudget))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 202 {
		t.Fatalf("POST returned %d, want 202", response.StatusCode)
	}
	receive(t, entered)

	cancel()
	receive(t, stopping)
	requireHTTPError(t, requestTask(handler, http.MethodPost, "/tasks", validBudget), 503, "processing has stopped")
	select {
	case err := <-finished:
		t.Fatalf("shutdown returned before accepted work was released: %v", err)
	default:
	}
	unblock()
	if err := receive(t, finished); err != nil {
		t.Fatal(err)
	}
	checkStatus(t, service, 1, Completed)
	select {
	case <-service.drained:
	default:
		t.Fatal("workers have not terminated")
	}
}

func TestShutdownDeadlineCancelsAcceptedWork(t *testing.T) {
	service := NewTaskService()
	entered := make(chan string, 2)
	service.processor = gatedCalculator{entered, make(chan struct{})}
	startTestPool(t, service, 1)
	task, err := service.CreateAndSubmit(context.Background(), sampleInput())
	if err != nil {
		t.Fatal(err)
	}
	receive(t, entered)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if err := shutdownApplication(ctx, &http.Server{}, service); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected reported shutdown timeout, got %v", err)
	}
	receive(t, service.drained)
	stored := checkStatus(t, service, task.ID, Pending)
	if stored.LastError != context.Canceled.Error() || stored.Result != (BudgetResult{}) {
		t.Fatalf("unexpected state after shutdown cancellation: %+v", stored)
	}
}

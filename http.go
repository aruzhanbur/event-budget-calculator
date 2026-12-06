package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"
)

type budgetRequest struct {
	EventName    string `json:"event_name"`
	Guests       int64  `json:"guests"`
	TicketPrice  int64  `json:"ticket_price"`
	FixedCosts   int64  `json:"fixed_costs"`
	CostPerGuest int64  `json:"cost_per_guest"`
}

type taskResponse struct {
	ID        int           `json:"id"`
	Status    Status        `json:"status"`
	Result    *BudgetResult `json:"result,omitempty"`
	LastError string        `json:"last_error,omitempty"`
}

type taskAPI struct {
	service *TaskService
}

func newTaskHandler(service *TaskService) http.Handler {
	api := taskAPI{service: service}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", api.create)
	mux.HandleFunc("GET /tasks/{id}", api.get)
	return mux
}

func (api taskAPI) create(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request *budgetRequest
	if err := decoder.Decode(&request); err != nil {
		writeDecodeError(w, err)
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeDecodeError(w, err)
		return
	}
	if request == nil {
		writeError(w, http.StatusBadRequest, "expected a JSON object")
		return
	}

	task, err := api.service.CreateAndSubmit(ctx, BudgetInput(*request))
	if err != nil {
		switch {
		case errors.Is(err, ErrQueueFull), errors.Is(err, ErrPoolStopped), errors.Is(err, ErrPoolNotStarted):
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusRequestTimeout, err.Error())
		default:
			writeError(w, http.StatusBadRequest, err.Error())
		}
		return
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(task.ID))
	writeJSON(w, http.StatusAccepted, taskResponse{ID: task.ID, Status: task.Status})
}

func (api taskAPI) get(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "task ID must be a positive integer")
		return
	}
	task, err := api.service.Get(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	response := taskResponse{ID: task.ID, Status: task.Status, LastError: task.LastError}
	if task.Status == Completed {
		response.Result = &task.Result
	}
	writeJSON(w, http.StatusOK, response)
}

func writeDecodeError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds 16 KiB")
		return
	}
	writeError(w, http.StatusBadRequest, "expected one valid JSON object with recognized fields")
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

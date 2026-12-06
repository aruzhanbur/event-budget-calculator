package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

type Status string

const (
	Pending    Status = "Pending"
	Queued     Status = "Queued"
	Processing Status = "Processing"
	Completed  Status = "Completed"
)

var (
	ErrNotFound     = errors.New("task not found")
	ErrInvalidState = errors.New("task must be pending")
)

// All money amounts are whole KZT, so calculations do not use floating point.
type BudgetInput struct {
	EventName    string
	Guests       int64
	TicketPrice  int64
	FixedCosts   int64
	CostPerGuest int64
}

func (input BudgetInput) Validate() error {
	if strings.TrimSpace(input.EventName) == "" {
		return errors.New("event name must not be empty")
	}
	if input.Guests < 0 || input.TicketPrice < 0 || input.FixedCosts < 0 || input.CostPerGuest < 0 {
		return errors.New("guest count and money amounts must not be negative")
	}
	// Check before multiplying or adding to prevent integer overflow.
	if input.Guests > 0 {
		if input.TicketPrice > math.MaxInt64/input.Guests {
			return errors.New("revenue is too large")
		}
		if input.CostPerGuest > (math.MaxInt64-input.FixedCosts)/input.Guests {
			return errors.New("total costs are too large")
		}
	}
	return nil
}

type BudgetResult struct {
	Revenue           int64 `json:"revenue"`
	TotalCosts        int64 `json:"total_costs"`
	Profit            int64 `json:"profit"`
	BreakEvenTickets  int64 `json:"break_even_tickets"`
	BreakEvenPossible bool  `json:"break_even_possible"`
}

type Task struct {
	ID        int
	Input     BudgetInput
	Status    Status
	Result    BudgetResult // Meaningful only when Status is Completed.
	LastError string       // Processing failure, retained until a retry.
}

// Processor separates budget calculation from task storage and lifecycle.
type Processor interface {
	CalculateContext(context.Context, BudgetInput) (BudgetResult, error)
}

type BudgetCalculator struct{}

func (calculator BudgetCalculator) Calculate(input BudgetInput) (BudgetResult, error) {
	return calculator.CalculateContext(context.Background(), input)
}

func (BudgetCalculator) CalculateContext(ctx context.Context, input BudgetInput) (BudgetResult, error) {
	if err := ctx.Err(); err != nil {
		return BudgetResult{}, err
	}
	if err := input.Validate(); err != nil {
		return BudgetResult{}, err
	}
	result := BudgetResult{
		Revenue:    input.Guests * input.TicketPrice,
		TotalCosts: input.FixedCosts + input.Guests*input.CostPerGuest,
	}
	result.Profit = result.Revenue - result.TotalCosts
	margin := input.TicketPrice - input.CostPerGuest
	if input.FixedCosts == 0 {
		// With no fixed costs, selling zero tickets already avoids a loss.
		result.BreakEvenPossible = true
	} else if margin > 0 {
		result.BreakEvenPossible = true
		result.BreakEvenTickets = input.FixedCosts / margin
		if input.FixedCosts%margin != 0 {
			result.BreakEvenTickets++
		}
	}
	return result, nil
}

type TaskService struct {
	mu          sync.RWMutex
	queue       chan int
	stopped     bool
	active      sync.WaitGroup
	tasks       map[int]Task
	nextID      int
	processor   Processor
	workContext context.Context
	cancelWork  context.CancelFunc
	taskTimeout time.Duration
	drained     chan struct{}
}

func NewTaskService() *TaskService {
	workContext, cancelWork := context.WithCancel(context.Background())
	return &TaskService{
		tasks:       make(map[int]Task),
		nextID:      1,
		processor:   BudgetCalculator{},
		workContext: workContext,
		cancelWork:  cancelWork,
		taskTimeout: 5 * time.Second,
		drained:     make(chan struct{}),
	}
}

func (service *TaskService) Create(input BudgetInput) (Task, error) {
	if err := input.Validate(); err != nil {
		return Task{}, err
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	task := Task{ID: service.nextID, Input: input, Status: Pending}
	service.tasks[task.ID] = task
	service.nextID++
	return task, nil
}

// Return a value copy: callers cannot change a task stored in the map.
func (service *TaskService) Get(id int) (Task, error) {
	service.mu.RLock()
	defer service.mu.RUnlock()
	return service.lookup(id)
}

// lookup requires the caller to hold a read or write lock.
func (service *TaskService) lookup(id int) (Task, error) {
	task, ok := service.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %d", ErrNotFound, id)
	}
	return task, nil
}

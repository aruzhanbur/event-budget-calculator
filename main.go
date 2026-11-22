package main

import "fmt"

func main() {
	service := NewTaskService()
	if err := service.Start(2, 3); err != nil {
		fmt.Println("Start error:", err)
		return
	}
	inputs := []BudgetInput{
		{EventName: "Student Party", Guests: 100, TicketPrice: 5000, FixedCosts: 200000, CostPerGuest: 1000},
		{EventName: "Small Concert", Guests: 50, TicketPrice: 3000, FixedCosts: 200000, CostPerGuest: 1000},
	}
	var accepted []int
	for _, input := range inputs {
		task, err := service.Create(input)
		if err != nil {
			fmt.Println("Create error:", err)
			continue
		}
		fmt.Printf("Task %d: %s | %s\n", task.ID, task.Input.EventName, task.Status)
		if err := service.Submit(task.ID); err != nil {
			fmt.Println("Submit error:", err)
			continue
		}
		accepted = append(accepted, task.ID)
		fmt.Printf("Submitted task %d\n", task.ID)
	}
	service.Shutdown()
	for _, id := range accepted {
		stored, err := service.Get(id)
		if err != nil {
			fmt.Println("Get error:", err)
			continue
		}
		fmt.Printf("\nTask %d: %s | %s\n", stored.ID, stored.Input.EventName, stored.Status)
		if stored.LastError != "" {
			fmt.Println("Calculation error:", stored.LastError)
			continue
		}
		fmt.Printf("Revenue: %d KZT\nTotal costs: %d KZT\nProfit: %d KZT\n",
			stored.Result.Revenue, stored.Result.TotalCosts, stored.Result.Profit)
		if stored.Result.BreakEvenPossible {
			fmt.Printf("Break-even tickets: %d\n\n", stored.Result.BreakEvenTickets)
		} else {
			fmt.Println("Break-even is impossible with these prices and costs.")
		}
	}
}

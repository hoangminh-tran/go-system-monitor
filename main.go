package main

import (
	"context"
	"fmt"
	"server-management/models"
	"server-management/monitors"
	"server-management/processor"
	"sync"
	"time"
)

func main() {
	// This creates a context ctx that can be canceled manually.
	// All goroutines that receive this ctx can listen for ctx.Done() and stop gracefully when cancel() is called.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Here Monitor is an interface.
	// Each element in the slice is a pointer to a struct (CPUMonitor, MemoryMonitor) that implements the Monitor interface.
	monitorList := []models.Monitor{
		&monitors.CPUMonitor{},
		&monitors.MemoryMonitor{},
		&monitors.NetworkMonitor{},
		&monitors.DiskMonitor{},
	}

	// WaitGroup ensures main waits for all monitors to finish
	var wg sync.WaitGroup

	// Channel used to send monitor results back to collector goroutine through channel
	systemStartChan := make(chan models.SystemStart)

	for _, monitor := range monitorList {
		wg.Add(1)
		go processor.RunMonitor(ctx, &wg, systemStartChan, monitor)
	}

	// Collector goroutine to receive data from monitors through channel
	go func() {
		for start := range systemStartChan {
			// Lock before writing to shared map to avoid race condition
			models.StartMutex.Lock()
			models.Starts[start.Name] = start
			models.StartMutex.Unlock()
		}
	}()

	// Ticker triggers printing every 4 seconds
	printTicker := time.NewTicker(4 * time.Second)
	go func() {
		for range printTicker.C {
			fmt.Println("=== System Status ===")

			for _, start := range models.Starts {
				models.StartMutex.Lock()
				fmt.Printf("[%s] %s\n", start.Name, start.Value)
				models.StartMutex.Unlock()
			}

			fmt.Println(processor.GetTopProcesses(ctx))
		}
	}()

	// Let the system run for 60 seconds
	time.Sleep(60 * time.Second)

	// Cancel the context → notify all goroutines to stop
	cancel()

	// Wait for all monitor goroutines to finish
	wg.Wait()

	// Close the channel so the collector goroutine stops
	close(systemStartChan)

	// Stop the ticker
	printTicker.Stop()
}

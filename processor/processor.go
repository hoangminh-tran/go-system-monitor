package processor

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"server-management/models"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/process"
)

// RunMonitor continuously checks a system metric using the provided Monitor implementation.
// It runs in its own goroutine, periodically collecting metric values and sending them to a channel.
// If a threshold is exceeded, it triggers an alert logging function.
func RunMonitor(ctx context.Context, wg *sync.WaitGroup, systemStartChan chan<- models.SystemStart, monitor models.Monitor) {
	defer wg.Done()

	// Create a ticker to trigger monitoring at a fixed interval (every 2 seconds).
	ticker := time.NewTicker(2 * time.Second)

	// Ensure ticker is stopped when function exits to free resources.
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			value, alert := monitor.Check(ctx)

			start := models.SystemStart{
				Name:  monitor.Name(),
				Value: value,
			}

			systemStartChan <- start

			if alert {
				LogAlert(start)
			}
		}
	}
}

func GetTopProcesses(ctx context.Context) string {
	var output string

	// Get total system memory (needed to calculate RAM usage % per process)
	vmStart, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return fmt.Sprintf("[Get Top Processes] Could not retrieve mem info: %v \n", err)
	}
	totalMemory := vmStart.Total

	// Get list of all running processes on the system
	processes, err := process.ProcessesWithContext(ctx)
	if err != nil {
		return fmt.Sprintf("[Get Top Processes] Could not retrieve process list: %v \n", err)
	}

	var wg sync.WaitGroup
	var cpuList, memList []models.ProcessStart

	// Buffered channel to collect process info
	// Size = len(processes) so goroutines won't block when sending
	procChan := make(chan models.ProcessStart, len(processes))

	// Launch a goroutine for each process to inspect CPU and memory usage
	for _, p := range processes {
		wg.Add(1)

		go func(proc *process.Process) {
			defer wg.Done()

			select {
			case <-ctx.Done():
				return
			default:
			}
			// Retrieve process name
			name, err := proc.NameWithContext(ctx)
			if err != nil {
				return
			}

			// Retrieve CPU usage percentage
			cpuPercent, err := proc.CPUPercentWithContext(ctx)
			if err != nil {
				return
			}

			// Retrieve memory usage information
			memInfo, err := proc.MemoryInfoWithContext(ctx)
			if err != nil {
				return
			}

			// RSS = Resident Set Size (actual RAM in use by the process)
			// Calculate RAM usage percentage relative to total system memory
			ramPercent := (float64(memInfo.RSS) / float64(totalMemory)) * 100

			if cpuPercent <= 1 || ramPercent <= 1 {
				return
			}

			// Get process creation time (in milliseconds since epoch)
			createTime, err := proc.CreateTimeWithContext(ctx)
			if err != nil {
				return
			}

			// Calculate how long the process has been running
			runningTime := time.Since(time.Unix(createTime/1000, 0))

			procChan <- models.ProcessStart{
				PID:         proc.Pid,
				Name:        name,
				CPUPercent:  cpuPercent,
				MemoryUsed:  memInfo.RSS,
				RamPercent:  ramPercent,
				RunningTime: runningTime,
			}
		}(p)
	}

	go func() {
		wg.Wait()
		close(procChan)
	}()

	// Read results from channel and categorize into CPU and memory lists
	for start := range procChan {
		if start.CPUPercent > 1 {
			cpuList = append(cpuList, start)
		}

		if start.RamPercent > 1 {
			memList = append(memList, start)
		}
	}

	sort.Slice(cpuList, func(i, j int) bool {
		return int(cpuList[i].CPUPercent) > int(cpuList[j].CPUPercent)
	})

	sort.Slice(memList, func(i, j int) bool {
		return int(memList[i].RamPercent) > int(memList[j].RamPercent)
	})

	// Build output string for top CPU processes
	output += "=== TOP CPU Consuming Processes === \n"
	for k, c := range cpuList[:min(5, len(cpuList))] {
		output += fmt.Sprintf("%d [%d] %s - CPU: %.2f%% - RAM: %.2f MB (%.2f%%) - RunningTime: %s \n",
			k+1,
			c.PID,
			c.Name,
			c.CPUPercent,
			float64(c.MemoryUsed)/1024.0/1024.0, // convert bytes → MB
			c.RamPercent,
			c.RunningTime,
		)
	}

	// Build output string for top memory processes
	output += "=== TOP RAM Consuming Processes === \n"
	for k, r := range memList[:min(5, len(memList))] {
		output += fmt.Sprintf("%d [%d] %s - CPU: %.2f%% - RAM: %.2f MB (%.2f%%) - RunningTime: %s \n",
			k+1,
			r.PID,
			r.Name,
			r.CPUPercent,
			float64(r.MemoryUsed)/1024.0/1024.0, // convert bytes → MB
			r.RamPercent,
			r.RunningTime,
		)
	}

	ExportToCSV(cpuList, memList)

	return output
}

// ExportToCSV writes the top 5 CPU-intensive and memory-intensive processes into a CSV file
func ExportToCSV(cpuList, memList []models.ProcessStart) {
	// Open or create the log file in append mode (write only).
	// Modes:
	//   - os.O_APPEND: always append new data at the end.
	//   - os.O_CREATE: create file if not already present.
	//   - os.O_WRONLY: open file for writing only.
	// Permission 0644 = owner (read+write), group (read), others (read).
	file, err := os.OpenFile("process_start.csv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Println("[Export To CSV] Failed to write CSV: ", err)
		return
	}
	defer file.Close()

	// Create a CSV writer that handles proper escaping, quoting, and line breaks.
	writer := csv.NewWriter(file)
	defer writer.Flush() // flush buffered data to the file at the end

	// Check if the file is empty (size = 0). If yes, write the CSV header row.
	if stat, err := file.Stat(); err == nil && stat.Size() == 0 {
		writer.Write([]string{"Timestamp", "PID", "Name", "CPU (%)", "RAM Used (MB)", "Ram Percent", "Running Time"})
	}

	// Get current timestamp in RFC3339 format (e.g. "2025-09-10T07:15:00Z").
	timestamp := time.Now().Format(time.RFC3339)

	for _, c := range cpuList[:min(5, len(cpuList))] {
		record := []string{
			timestamp,
			strconv.Itoa((int)(c.PID)),
			c.Name,
			fmt.Sprintf("%.2f", c.CPUPercent),
			fmt.Sprintf("%.2f", float64(c.MemoryUsed)/1024.0/1024.0),
			fmt.Sprintf("%.2f", c.RamPercent),
			c.RunningTime.String(),
		}
		writer.Write(record)
	}

	for _, m := range memList[:min(5, len(memList))] {
		record := []string{
			timestamp,
			strconv.Itoa((int)(m.PID)),
			m.Name,
			fmt.Sprintf("%.2f", m.CPUPercent),
			fmt.Sprintf("%.2f", float64(m.MemoryUsed)/1024.0/1024.0),
			fmt.Sprintf("%.2f", m.RamPercent),
			m.RunningTime.String(),
		}
		writer.Write(record)
	}
}

// LogAlert writes a system alert to a file in case of threshold violation.
func LogAlert(start models.SystemStart) {
	// Lock the shared resource (file writing) to avoid race conditions.
	models.StartMutex.Lock()
	// Unlock after function completes (safe cleanup).
	defer models.StartMutex.Unlock()

	// Open or create the log file in append mode (write only).
	// Modes:
	//   - os.O_APPEND: always append new data at the end.
	//   - os.O_CREATE: create file if not already present.
	//   - os.O_WRONLY: open file for writing only.
	// Permission 0644 = owner (read+write), group (read), others (read).
	file, err := os.OpenFile("alert.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Println("[Log Alert] Failed to write log: ", err)
		return
	}
	defer file.Close()

	// Get current timestamp in RFC3339 format (e.g. "2025-09-10T07:15:00Z").
	timestamp := time.Now().Format(time.RFC3339)
	logLine := fmt.Sprintf("[%s] ALERT: %s = %s \n", timestamp, start.Name, start.Value)

	file.WriteString(logLine)
}

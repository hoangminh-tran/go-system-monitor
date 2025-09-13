package monitors

import (
	"context"
	"fmt"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
)

type CPUMonitor struct {
}

func (m *CPUMonitor) Name() string {
	return "CPU"
}

func (m *CPUMonitor) Check(ctx context.Context) (string, bool) {
	// Calculate CPU usage percentage.
	// 1*time.Second → measurement interval (averages usage over 1s)
	// false → calculate as overall average across all CPU cores
	cpuStart, err := cpu.PercentWithContext(ctx, 1*time.Second, false)
	if err != nil || len(cpuStart) == 0 {
		return fmt.Sprintf("[CPU Monitor] Could not retrieve CPU Info: %v \n", err), false
	}

	// cpuStart is a slice. With "false", it contains 1 element = overall CPU %
	// Take the first element (index 0)
	value := fmt.Sprintf("%.2f%%", cpuStart[0])

	return value, cpuStart[0] > 60
}

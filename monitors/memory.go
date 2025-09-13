package monitors

import (
	"context"
	"fmt"

	"github.com/shirou/gopsutil/v4/mem"
)

type MemoryMonitor struct {
}

func (m *MemoryMonitor) Name() string {
	return "Memmory"
}

func (m *MemoryMonitor) Check(ctx context.Context) (string, bool) {
	// Query system virtual memory statistics (total, used, free, usage % ...)
	vmStart, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return fmt.Sprintf("[Memory Monitor] Could not retrieve Memory Info: %v \n", err), false
	}

	value := fmt.Sprintf("%.2f%%", vmStart.UsedPercent)

	return value, vmStart.UsedPercent > 60
}

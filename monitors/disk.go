package monitors

import (
	"context"
	"fmt"
	"runtime"

	"github.com/shirou/gopsutil/v4/disk"
)

type DiskMonitor struct {
}

func (m *DiskMonitor) Name() string {
	return "Disk"
}

func (m *DiskMonitor) Check(ctx context.Context) (string, bool) {
	// Default root path to check (Linux/MacOS uses "/", Windows uses "C:")
	path := "/"
	if runtime.GOOS == "windows" {
		path = "C:"
	}

	// Query disk usage for the chosen path (total, used, free, %used)
	diskStart, err := disk.UsageWithContext(ctx, path)
	if err != nil {
		return fmt.Sprintf("[Disk Monitor] Could not retrieve Disk Info: %v \n", err), false
	}

	// Format percentage into a string
	value := fmt.Sprintf("%.2f%%", diskStart.UsedPercent)

	return value, diskStart.UsedPercent > 60
}

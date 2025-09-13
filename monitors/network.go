package monitors

import (
	"context"
	"fmt"

	"github.com/shirou/gopsutil/v4/net"
)

type NetworkMonitor struct {
}

func (m *NetworkMonitor) Name() string {
	return "Network"
}

func (m *NetworkMonitor) Check(ctx context.Context) (string, bool) {
	// Get network I/O statistics for all interfaces combined.
	// Includes bytes sent, bytes received, errors ...
	networkStart, err := net.IOCountersWithContext(ctx, false)
	if err != nil || len(networkStart) == 0 {
		return fmt.Sprintf("[Network Monitor] Could not retrieve Network Info: %v \n", err), false
	}

	// Convert raw byte counts into kilobytes for readability
	value := fmt.Sprintf("Send: %d KB, Recv: %d KB", networkStart[0].BytesSent/1024, networkStart[0].BytesRecv/1024)
	return value, false
}

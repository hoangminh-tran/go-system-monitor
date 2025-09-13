package models

import (
	"context"
	"sync"
	"time"
)

type Monitor interface {
	Name() string
	Check(ctx context.Context) (string, bool)
}

type SystemStart struct {
	Name  string
	Value string
}

type ProcessStart struct {
	PID         int32
	Name        string
	CPUPercent  float64
	MemoryUsed  uint64
	RamPercent  float64
	RunningTime time.Duration
}

var (
	StartMutex sync.Mutex
	Starts     = map[string]SystemStart{}
)

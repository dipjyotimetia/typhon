//go:build !linux

package httpadapter

import "time"

func threadCPU() (time.Duration, bool) { return 0, false }

//go:build !linux

package cli

func processResourceLimits() (processMemory, float64) { return processMemory{}, 0 }

package k8s

import (
	"testing"

	"go.uber.org/goleak"
)

// Observe and its log goroutine must never outlive their context.
func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

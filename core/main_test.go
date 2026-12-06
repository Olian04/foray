package core

import (
	"testing"

	"go.uber.org/goleak"
)

// Launch and Watch spawn goroutines; none may outlive its work.
func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

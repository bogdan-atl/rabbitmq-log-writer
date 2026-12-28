package config

import (
	"strings"
	"testing"
)

func TestInvalidMasterPort(t *testing.T) {
	t.Setenv("CLUSTER_MODE", "client")
	for _, port := range []string{"323833", "0", "oops", "-1"} {
		t.Setenv("MASTER_PORT", port)
		if _, err := LoadFromEnv(); err == nil || !strings.Contains(err.Error(), "MASTER_PORT") {
			t.Fatalf("port %v: %v", port, err)
		}
	}
}

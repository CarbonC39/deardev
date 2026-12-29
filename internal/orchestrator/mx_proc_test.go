package orchestrator

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func TestMXVerifiedProcessIdentity(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux /proc")
	}
	p := verifyMXProcess(os.Getpid())
	if p == nil || p.PID != os.Getpid() || p.UID != os.Getuid() || p.StartTime <= 0 || p.Comm == "" {
		t.Fatalf("verified process = %+v", p)
	}
	c := store.MXConnection{AgentPID: p.PID, AgentProcStartTime: p.StartTime, AgentProcUID: p.UID}
	if isMXProcessStale(c) {
		t.Fatal("live verified process marked stale")
	}
	c.AgentProcStartTime++
	if !isMXProcessStale(c) {
		t.Fatal("different process starttime did not mark process stale")
	}
	c.AgentProcStartTime = p.StartTime
	c.AgentProcUID++
	if !isMXProcessStale(c) {
		t.Fatal("different UID did not mark process stale")
	}
	c.AgentPID = 1 << 30
	if !isMXProcessStale(c) || verifyMXProcess(c.AgentPID) != nil {
		t.Fatal("missing PID was accepted")
	}
}

func TestMXProcStatCommAndZombie(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stat")
	const comm = "worker ) name"
	for _, state := range []string{"S", "Z"} {
		must(t, os.WriteFile(path, []byte("22 ("+comm+") "+state+strings.Repeat(" 0", 18)+" 123 456\n"), 0600))
		start, name, ok := readMXProcStat(path)
		if ok != (state == "S") || ok && (start != 123 || name != comm) {
			t.Fatalf("state %s: start=%d comm=%q valid=%t", state, start, name, ok)
		}
	}
}

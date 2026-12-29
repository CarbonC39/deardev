package orchestrator

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func verifyMXProcess(pid int) *store.MXProcessIdentity {
	if pid <= 0 || runtime.GOOS != "linux" {
		return nil
	}
	path := fmt.Sprintf("/proc/%d/", pid)
	start, _, ok := readMXProcStat(path + "stat")
	if !ok {
		return nil
	}
	status, err := os.ReadFile(path + "status")
	if err != nil {
		return nil
	}
	for _, line := range strings.Split(string(status), "\n") {
		value, found := strings.CutPrefix(line, "Uid:")
		if !found {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 4 {
			return nil
		}
		uid, err := strconv.Atoi(fields[0])
		if err != nil || uid != os.Getuid() {
			return nil
		}
		// Check the process again so PID reuse between reads cannot pair
		// the starttime of one process with the UID of another.
		after, comm, ok := readMXProcStat(path + "stat")
		if !ok || after != start {
			return nil
		}
		return &store.MXProcessIdentity{PID: pid, UID: uid, StartTime: start, Comm: comm}
	}
	return nil
}

func readMXProcStat(path string) (startTime int64, comm string, ok bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, "", false
	}
	stat := string(raw)
	open, close := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
	if open < 0 || close <= open {
		return 0, "", false
	}
	fields := strings.Fields(stat[close+1:])
	// The first field after comm is field 3 (state).
	if len(fields) <= 19 || fields[0] == "Z" || fields[0] == "X" {
		return 0, "", false
	}
	startTime, err = strconv.ParseInt(fields[19], 10, 64)
	return startTime, stat[open+1 : close], err == nil && startTime > 0
}

func isMXProcessStale(c store.MXConnection) bool {
	if c.AgentPID <= 0 || c.AgentProcStartTime <= 0 || runtime.GOOS != "linux" {
		return false
	}
	p := verifyMXProcess(c.AgentPID)
	return p == nil || p.StartTime != c.AgentProcStartTime || p.UID != c.AgentProcUID
}

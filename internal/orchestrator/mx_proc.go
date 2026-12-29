package orchestrator

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/power"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func readMXProcess(pid int) (process store.MXProcessIdentity, ppid int) {
	if pid <= 0 || runtime.GOOS != "linux" {
		return store.MXProcessIdentity{}, 0
	}
	path := fmt.Sprintf("/proc/%d/", pid)
	start, _, _, ok := readMXProcStat(path + "stat")
	if !ok {
		return store.MXProcessIdentity{}, 0
	}
	status, err := os.ReadFile(path + "status")
	if err != nil {
		return store.MXProcessIdentity{}, 0
	}
	for _, line := range strings.Split(string(status), "\n") {
		value, found := strings.CutPrefix(line, "Uid:")
		if !found {
			continue
		}
		fields := strings.Fields(value)
		if len(fields) != 4 {
			return store.MXProcessIdentity{}, 0
		}
		uid, err := strconv.Atoi(fields[0])
		if err != nil || uid != os.Getuid() {
			return store.MXProcessIdentity{}, 0
		}
		// Check the process again so PID reuse between reads cannot pair
		// the starttime of one process with the UID of another.
		after, comm, ppid, ok := readMXProcStat(path + "stat")
		if !ok || after != start {
			return store.MXProcessIdentity{}, 0
		}
		return store.MXProcessIdentity{PID: pid, UID: uid, StartTime: start, Comm: comm}, ppid
	}
	return store.MXProcessIdentity{}, 0
}

func readMXProcStat(path string) (startTime int64, comm string, ppid int, ok bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, "", 0, false
	}
	stat := string(raw)
	open, close := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
	if open < 0 || close <= open {
		return 0, "", 0, false
	}
	fields := strings.Fields(stat[close+1:])
	// The first field after comm is field 3 (state).
	if len(fields) <= 19 || fields[0] == "Z" || fields[0] == "X" {
		return 0, "", 0, false
	}
	ppid, parentErr := strconv.Atoi(fields[1])
	startTime, err = strconv.ParseInt(fields[19], 10, 64)
	return startTime, stat[open+1 : close], ppid, parentErr == nil && err == nil && startTime > 0
}

func isMXProcessStale(c store.MXConnection) bool {
	if c.AgentPID <= 0 || c.AgentProcStartTime <= 0 || runtime.GOOS != "linux" {
		return false
	}
	p, _ := readMXProcess(c.AgentPID)
	return p.StartTime != c.AgentProcStartTime || p.UID != c.AgentProcUID || p.Comm != c.AgentProcComm
}

// ownedMXProcess walks the Unix socket caller's lineage. A zero claim finds
// the nearest matching agent, including when a shell launched the IPC client.
func ownedMXProcess(ctx context.Context, claimedPID int, agent string) *store.MXProcessIdentity {
	pid, uid, ok := ipc.PeerCredentials(ctx)
	if !ok || uid != os.Getuid() || !ipc.ValidMXAgent(agent) || agent == "standalone" || claimedPID < 0 {
		return nil
	}
	// Parents must have started before their children. This also bounds any
	// repeated PID encountered during concurrent process exit and reuse.
	var child store.MXProcessIdentity
	for pid > 0 {
		p, ppid := readMXProcess(pid)
		if p.PID == 0 || (child.PID != 0 && (p.StartTime > child.StartTime || p.PID == child.PID)) {
			return nil
		}
		if claimedPID == 0 || claimedPID == pid {
			if power.MatchesVerifiedProcess(verifiedMXProcess(p), []string{agent}) {
				return &p
			}
			if claimedPID != 0 {
				return nil
			}
		}
		child, pid = p, ppid
	}
	return nil
}

func verifiedMXProcess(p store.MXProcessIdentity) power.VerifiedProcess {
	return power.VerifiedProcess{PID: p.PID, StartTime: uint64(p.StartTime), UID: p.UID, Comm: p.Comm}
}

func mxRecordedProcess(c store.MXConnection) store.MXProcessIdentity {
	return store.MXProcessIdentity{PID: c.AgentPID, StartTime: c.AgentProcStartTime, UID: c.AgentProcUID, Comm: c.AgentProcComm}
}

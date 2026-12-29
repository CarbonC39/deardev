package matrix

import "testing"

func TestConnectionCommands(t *testing.T) {
	for _, tc := range []struct {
		body   string
		thread bool
		kind   CommandKind
		target string
	}{
		{"!info #c1", false, CmdTask, "#c1"},
		{"!info", true, CmdTask, ""},
		{"!disconnect", false, CmdUnknown, ""},
		{"!disconnect", true, CmdDisconnect, ""},
		{"!close C2", false, CmdDisconnect, "C2"},
		{"!close c1 c2", true, CmdUnknown, ""},
		{"!info c1 -- note", true, CmdUnknown, ""},
	} {
		cmd, ok := ParseCommandInContext(tc.body, tc.thread, false)
		if !ok || cmd.Kind != tc.kind || cmd.Target != tc.target {
			t.Errorf("%q in thread %t: %+v", tc.body, tc.thread, cmd)
		}
	}
}

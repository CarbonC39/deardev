package main

import (
	"os/exec"
	"reflect"
	"testing"
)

func TestResolveEditor(t *testing.T) {
	for _, tc := range []struct {
		name, visual, editor, available, want string
		calls                                 []string
	}{
		{name: "visual precedence", visual: " vim -f ", editor: "nano", want: "vim -f"},
		{name: "editor fallback", visual: "  ", editor: " nano ", want: "nano"},
		{name: "path fallback", available: "nvim", want: "/bin/nvim", calls: []string{"sensible-editor", "editor", "nano", "vim", "nvim"}},
		{name: "no editor", calls: []string{"sensible-editor", "editor", "nano", "vim", "nvim", "vi"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("VISUAL", tc.visual)
			t.Setenv("EDITOR", tc.editor)
			original := lookPath
			t.Cleanup(func() { lookPath = original })
			var calls []string
			lookPath = func(name string) (string, error) {
				calls = append(calls, name)
				if name == tc.available {
					return "/bin/" + name, nil
				}
				return "", exec.ErrNotFound
			}
			got, err := resolveEditor()
			if tc.want == "" {
				if err == nil || err.Error() != "no editor found; set $VISUAL or $EDITOR" {
					t.Fatalf("resolveEditor() error = %v", err)
				}
			} else if err != nil || got != tc.want {
				t.Fatalf("resolveEditor() = %q, %v, want %q", got, err, tc.want)
			}
			if !reflect.DeepEqual(calls, tc.calls) {
				t.Errorf("PATH probes = %v, want %v", calls, tc.calls)
			}
		})
	}
}

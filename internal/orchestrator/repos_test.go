package orchestrator

import (
	"context"
	"testing"
)

func TestForgejoOriginName(t *testing.T) {
	original := resolveSSHHost
	t.Cleanup(func() { resolveSSHHost = original })
	resolveSSHHost = func(_ context.Context, host string) (string, string, error) {
		switch host {
		case "work-forge":
			return "forge.example", "22", nil
		case "internal-forge":
			return "git.internal", "2222", nil
		case "-option":
			t.Fatal("SSH lookup received an option-like host")
		}
		return host, "22", nil
	}

	for _, tc := range []struct {
		name, origin string
		aliases      []string
		match        bool
	}{
		{"http canonical", "https://FORGE.EXAMPLE:8443/owner/repo.git", nil, true},
		{"http wrong port", "https://forge.example/owner/repo.git", nil, false},
		{"ssh canonical", "ssh://git@forge.example:2222/owner/repo.git", nil, true},
		{"ssh alternate domain", "git@git.internal:owner/repo.git", []string{"GIT.INTERNAL"}, true},
		{"http alternate domain", "https://git.internal:9443/owner/repo.git", []string{"git.internal"}, true},
		{"explicit port matches", "ssh://git@git.internal:2222/owner/repo.git", []string{"git.internal:2222"}, true},
		{"explicit port differs", "ssh://git@git.internal:2223/owner/repo.git", []string{"git.internal:2222"}, false},
		{"explicit port missing", "git@git.internal:owner/repo.git", []string{"git.internal:2222"}, false},
		{"host without port", "ssh://git@git.internal:2223/owner/repo.git", []string{"git.internal"}, true},
		{"ssh resolved canonical", "git@work-forge:owner/repo.git", nil, true},
		{"ssh resolved alias", "ssh://git@internal-forge:2222/owner/repo.git", []string{"git.internal:2222"}, true},
		{"ssh resolved configured port", "git@internal-forge:owner/repo.git", []string{"git.internal:2222"}, true},
		{"unmatched", "git@other.example:owner/repo.git", nil, false},
		{"option-like host", "git@-option:owner/repo.git", []string{"-option"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := ""
			if tc.match {
				want = "owner/repo"
			}
			if got := forgejoOriginName(t.Context(), tc.origin, "https://forge.example:8443", tc.aliases); got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		})
	}
}

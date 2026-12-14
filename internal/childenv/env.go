package childenv

import (
	"context"
	"slices"
	"strings"
)

type secretsKey struct{}

func WithSecrets(ctx context.Context, names ...string) context.Context {
	keys := make([]string, 0, len(names))
	for _, name := range names {
		if key := strings.TrimPrefix(strings.TrimSpace(name), "$"); key != "" {
			keys = append(keys, key)
		}
	}
	return context.WithValue(ctx, secretsKey{}, keys)
}

func Filter(ctx context.Context, env []string) []string {
	names, _ := ctx.Value(secretsKey{}).([]string)
	return slices.DeleteFunc(env, func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return key == "FORGEJO_TOKEN" || key == "MATRIX_ACCESS_TOKEN" || slices.Contains(names, key)
	})
}

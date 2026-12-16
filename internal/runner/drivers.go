package runner

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// OverrideField describes a driver option that can be changed in SQLite.
type OverrideField struct {
	Key, Type, Description string
}

// DriverSpec describes a headless driver. Drivers must disable interactive
// prompts and must never block waiting for input on stdin.
type DriverSpec struct {
	Name, DefaultBin string
	OverrideFields   []OverrideField
	// DefaultOptions defines the accepted keys, their types and defaults.
	// The registry supplies bin and extra_args for every driver.
	DefaultOptions func() map[string]any
	// Build receives validated options with defaults applied.
	Build func(map[string]any) (Runner, error)
}

var drivers = map[string]DriverSpec{}

func driverKey(name string) string { return strings.ToLower(strings.TrimSpace(name)) }

// RegisterDriver registers a driver during package initialization.
func RegisterDriver(spec DriverSpec) {
	spec.Name = driverKey(spec.Name)
	if spec.Name == "" || IsKnownDriver(spec.Name) {
		panic(fmt.Sprintf("empty or duplicate runner driver name %q", spec.Name))
	}
	switch {
	case strings.TrimSpace(spec.DefaultBin) == "":
		panic(fmt.Sprintf("runner driver %q has a blank default bin", spec.Name))
	case spec.DefaultOptions == nil:
		panic(fmt.Sprintf("runner driver %q has no DefaultOptions function", spec.Name))
	case spec.Build == nil:
		panic(fmt.Sprintf("runner driver %q has no Build function", spec.Name))
	case spec.DefaultOptions() == nil:
		panic(fmt.Sprintf("runner driver %q has a nil default options map", spec.Name))
	}
	spec.OverrideFields = slices.Clone(spec.OverrideFields)
	drivers[spec.Name] = spec
}

func DriverNames() []string { return slices.Sorted(maps.Keys(drivers)) }

func DefaultDriverName() string {
	if IsKnownDriver("agy") {
		return "agy"
	}
	for _, name := range DriverNames() {
		return name
	}
	return ""
}

func IsKnownDriver(name string) bool {
	_, ok := drivers[driverKey(name)]
	return ok
}

func LookupDriver(name string) (DriverSpec, bool) {
	spec, ok := drivers[driverKey(name)]
	spec.OverrideFields = slices.Clone(spec.OverrideFields)
	return spec, ok
}

func FormatDriverList(sep string) string { return strings.Join(DriverNames(), sep) }

// ResolveOptions checks configured options and returns independent option maps
// for all registered drivers. TOML arrays are normalized to string slices.
func ResolveOptions(configs map[string]map[string]any) (map[string]map[string]any, error) {
	resolved := make(map[string]map[string]any, len(drivers))
	for _, name := range DriverNames() {
		spec := drivers[name]
		opts := spec.DefaultOptions()
		opts["bin"] = spec.DefaultBin
		opts["extra_args"] = []string(nil)
		resolved[name] = opts
	}
	seen := make(map[string]bool)
	for _, name := range slices.Sorted(maps.Keys(configs)) {
		canonical := driverKey(name)
		opts, ok := resolved[canonical]
		if !ok {
			return nil, fmt.Errorf("unknown runner driver %q (expected %s)", name, FormatDriverList(", "))
		}
		if seen[canonical] {
			return nil, fmt.Errorf("duplicate configuration for runner %q", canonical)
		}
		seen[canonical] = true
		for _, key := range slices.Sorted(maps.Keys(configs[name])) {
			value := configs[name][key]
			path := "runners." + name + "." + key
			switch fallback := opts[key].(type) {
			case string:
				if s, ok := value.(string); ok {
					if fallback != "" && strings.TrimSpace(s) == "" {
						return nil, fmt.Errorf("%s must not be blank", path)
					}
					opts[key] = s
					continue
				}
			case bool:
				if b, ok := value.(bool); ok {
					opts[key] = b
					continue
				}
			case []string:
				switch v := value.(type) {
				case []string:
					opts[key] = slices.Clone(v)
					continue
				case []any:
					args := make([]string, len(v))
					for i, item := range v {
						arg, ok := item.(string)
						if !ok {
							return nil, fmt.Errorf("%s[%d]: expected string, got %T", path, i, item)
						}
						args[i] = arg
					}
					opts[key] = args
					continue
				}
			case nil:
				return nil, fmt.Errorf("unknown runner option %s", path)
			}
			return nil, fmt.Errorf("%s: expected %T, got %T", path, opts[key], value)
		}
	}
	return resolved, nil
}

func BuildRegistry(runnerConfigs map[string]map[string]any) (*Registry, error) {
	options, err := ResolveOptions(runnerConfigs)
	if err != nil {
		return nil, err
	}
	var runners []Runner
	for _, name := range DriverNames() {
		r, err := drivers[name].Build(options[name])
		if err != nil {
			return nil, fmt.Errorf("build runner %q: %w", name, err)
		}
		runners = append(runners, r)
	}
	return NewRegistry(runners...), nil
}

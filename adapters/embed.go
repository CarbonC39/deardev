package adapters

import "embed"

// FS embeds thin standalone Matrix adapters for supported coding agents.
//
//go:embed pi/deardev-mx.ts opencode/deardev-mx.ts
var FS embed.FS

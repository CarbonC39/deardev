package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

var lookPath = exec.LookPath

func resolveEditor() (string, error) {
	for _, name := range []string{"VISUAL", "EDITOR"} {
		if editor := strings.TrimSpace(os.Getenv(name)); editor != "" {
			return editor, nil
		}
	}
	for _, name := range []string{"sensible-editor", "editor", "nano", "vim", "nvim", "vi"} {
		if path, err := lookPath(name); err == nil {
			if strings.ContainsAny(path, " \t\n'\"\\$`;&|<>()*?[]{}#!~") {
				return "'" + strings.ReplaceAll(path, "'", "'\"'\"'") + "'", nil
			}
			return path, nil
		}
	}
	return "", errors.New("no editor found; set $VISUAL or $EDITOR")
}

func runEditor(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer, filePath string) error {
	editor, err := resolveEditor()
	if err != nil {
		return err
	}
	process := exec.CommandContext(ctx, "sh", "-c", editor+` "$1"`, "--", filePath)
	process.Stdin = stdin
	process.Stdout = stdout
	process.Stderr = stderr
	if err := process.Run(); err != nil {
		return fmt.Errorf("editor %q failed: %w", editor, err)
	}
	return nil
}

package orchestrator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func validArtifactID(id string) bool {
	return id != "" && id != "." && id != ".." && filepath.IsLocal(id) && filepath.Base(id) == id
}

func openArtifacts(dataDir string, create bool) (*os.Root, error) {
	if create {
		if err := os.MkdirAll(dataDir, 0700); err != nil {
			return nil, err
		}
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openArtifactChild(root, "tasks", create)
}

func inspectArtifactChild(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlinked %s directory", name)
	}
	if !info.IsDir() {
		return fmt.Errorf("artifact %q is not a directory", name)
	}
	return nil
}

func openArtifactChild(root *os.Root, name string, create bool) (*os.Root, error) {
	if !validArtifactID(name) {
		return nil, fmt.Errorf("invalid artifact component %q", name)
	}
	err := inspectArtifactChild(root, name)
	if create && errors.Is(err, os.ErrNotExist) {
		if mkErr := root.Mkdir(name, 0700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return nil, mkErr
		}
		err = inspectArtifactChild(root, name)
	}
	if err != nil {
		return nil, err
	}
	return root.OpenRoot(name)
}

func removeTaskArtifacts(dataDir, id string, docsOnly bool) error {
	if !validArtifactID(id) {
		return fmt.Errorf("invalid task ID %q", id)
	}
	root, err := openArtifacts(dataDir, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	if docsOnly {
		task, err := openArtifactChild(root, id, false)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		defer task.Close()
		return task.RemoveAll("docs")
	}
	if err := inspectArtifactChild(root, id); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return root.RemoveAll(id)
}

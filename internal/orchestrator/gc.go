package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func validArtifactID(id string) bool {
	return id != "" && id != "." && filepath.IsLocal(id) && filepath.Base(id) == id
}

func taskArtifactPath(dataDir, id string) (string, error) {
	if !validArtifactID(id) {
		return "", fmt.Errorf("invalid task ID %q", id)
	}
	parent := filepath.Join(dataDir, "tasks")
	for _, dir := range []string{dataDir, parent} {
		info, err := os.Lstat(dir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		if err == nil && !info.IsDir() {
			return "", fmt.Errorf("artifact parent %q must be a directory", dir)
		}
	}
	return filepath.Join(parent, id), nil
}

func removeTaskArtifacts(dataDir, id string) error {
	path, err := taskArtifactPath(dataDir, id)
	if err != nil {
		return err
	}
	return os.RemoveAll(path)
}

// GC removes expired artifacts for inactive tasks whose worktrees are gone.
func (o *Orchestrator) GC(ctx context.Context, dryRun bool) (*ipc.GCResponse, error) {
	result := &ipc.GCResponse{DryRun: dryRun, Removed: []string{}}
	retention := o.cfg.Docs.Retention.Std()
	if retention <= 0 {
		result.Message = "Task artifact retention is disabled"
		return result, nil
	}
	tasks, err := o.store.ListTasks(ctx, 0)
	if err != nil {
		return nil, err
	}
	cutoff := time.Now().Add(-retention)
	var errs []error
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := o.collectTaskArtifacts(ctx, task.ID, cutoff, result); err != nil {
			errs = append(errs, fmt.Errorf("collect task %s: %w", task.ID, err))
		}
	}
	if !dryRun && ctx.Err() == nil {
		if _, err := o.store.PruneMX(ctx, cutoff); err != nil {
			errs = append(errs, fmt.Errorf("prune standalone Matrix records: %w", err))
		}
	}
	verb := "Removed"
	if dryRun {
		verb = "Would remove"
	}
	result.Message = fmt.Sprintf("%s %d paths (%d bytes)", verb, len(result.Removed), result.ReclaimedBytes)
	return result, errors.Join(errs...)
}

func (o *Orchestrator) collectTaskArtifacts(ctx context.Context, id string, cutoff time.Time, result *ipc.GCResponse) error {
	if !validArtifactID(id) || !o.tracker.ReserveClean(id) {
		return nil
	}
	defer o.tracker.release(id)
	t, err := o.store.GetTask(ctx, id)
	if err != nil {
		return err
	}
	switch t.Status {
	case store.StatusCleaned, store.StatusFailed, store.StatusIdle:
	default:
		return nil
	}
	finished := t.UpdatedAt
	if t.FinishedAt != nil {
		finished = *t.FinishedAt
	}
	if finished.After(cutoff) {
		return nil
	}
	if t.WorktreePath != "" {
		if _, err := os.Lstat(t.WorktreePath); !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	dir, err := taskArtifactPath(o.cfg.DataDir, id)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var size int64
	if err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			size += info.Size()
		}
		return nil
	}); err != nil {
		return err
	}
	if !result.DryRun {
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
	}
	result.Removed = append(result.Removed, dir)
	result.ReclaimedBytes += size
	return nil
}

func (o *Orchestrator) runGC(ctx context.Context) {
	if o.cfg.Docs.Retention <= 0 {
		return
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if _, err := o.GC(ctx, false); err != nil && ctx.Err() == nil {
			o.logger.Printf("retention GC: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

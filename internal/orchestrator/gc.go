package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

// GC removes abandoned document stages and expired task artifacts.
func (o *Orchestrator) GC(ctx context.Context, dryRun bool) (*ipc.GCResponse, error) {
	cfg := o.runtime(ctx).Config
	root, err := openArtifacts(cfg.DataDir, false)
	if errors.Is(err, os.ErrNotExist) {
		return &ipc.GCResponse{DryRun: dryRun, Removed: []string{}, Message: "No task artifacts"}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan task artifacts: %w", err)
	}
	defer root.Close()
	dirs, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, err
	}
	tasks, err := o.store.ListTasks(ctx, 0)
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		ids[t.ID] = true
	}
	// Include directories without metadata, since interrupted staging can leave them.
	for _, dir := range dirs {
		if (dir.IsDir() || dir.Type()&os.ModeSymlink != 0) && !ids[dir.Name()] {
			tasks = append(tasks, &store.Task{ID: dir.Name()})
		}
	}
	result := &ipc.GCResponse{DryRun: dryRun, Removed: []string{}}
	var errs []error
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if !validArtifactID(task.ID) {
			continue
		}
		if err := o.gcTask(ctx, root, task.ID, ids[task.ID], cfg.TaskDir(task.ID), time.Duration(cfg.Docs.Retention), result); err != nil {
			errs = append(errs, fmt.Errorf("collect task %s: %w", task.ID, err))
		}
	}
	verb := "Removed"
	if dryRun {
		verb = "Would remove"
	}
	result.Message = fmt.Sprintf("%s %d paths (%d bytes)", verb, len(result.Removed), result.ReclaimedBytes)
	return result, errors.Join(errs...)
}

func (o *Orchestrator) gcTask(ctx context.Context, root *os.Root, id string, known bool, dir string, retention time.Duration, result *ipc.GCResponse) error {
	if !o.tracker.ReserveClean(id) {
		return nil
	}
	defer o.tracker.release(id)
	t := &store.Task{}
	if known {
		var err error
		t, err = o.store.GetTask(ctx, id)
		if err != nil {
			return err
		}
	}
	if t.Status == store.StatusRunning || t.Status == store.StatusQueued {
		return nil
	}
	taskRoot, err := openArtifactChild(root, id, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer taskRoot.Close()
	entries, err := fs.ReadDir(taskRoot.FS(), ".")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), ".docs-stage-") {
			if err := resultRemove(result, taskRoot, entry.Name(), filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	if retention <= 0 || t.FinishedAt == nil || time.Since(*t.FinishedAt) < retention {
		return nil
	}
	switch t.Status {
	case store.StatusCleaned, store.StatusFailed, store.StatusStopped:
	case store.StatusReview:
		if t.PRNumber <= 0 {
			return nil
		}
		merged, _, err := o.store.GetKV(ctx, kvPRMergedPref+id)
		if err != nil {
			return err
		}
		closed, _, err := o.store.GetKV(ctx, kvPRClosedPref+id)
		if err != nil {
			return err
		}
		number := strconv.Itoa(t.PRNumber)
		if merged != number {
			closedNumber, stamp, ok := strings.Cut(closed, ":")
			if _, err := time.Parse(time.RFC3339, stamp); !ok || err != nil || closedNumber != number {
				return nil
			}
			if o.forgejo == nil {
				return nil
			}
			owner, repo, ok := splitOwnerRepo(t.Repo)
			if !ok {
				return fmt.Errorf("invalid repository %q", t.Repo)
			}
			pr, err := o.forgejo.GetPR(ctx, owner, repo, t.PRNumber)
			if err != nil {
				return fmt.Errorf("reconfirm PR closure: %w", err)
			}
			if !pr.Merged && strings.EqualFold(pr.State, "open") {
				if result.DryRun {
					return nil
				}
				return o.store.DeleteKV(ctx, kvPRClosedPref+id)
			}
			if !pr.Merged && !strings.EqualFold(pr.State, "closed") {
				return fmt.Errorf("unexpected PR state %q", pr.State)
			}
		}
	default:
		return nil
	}
	if t.Status == store.StatusCleaned || t.WorktreePath == "" {
		return resultRemove(result, root, id, dir)
	}
	if _, err := os.Lstat(t.WorktreePath); errors.Is(err, os.ErrNotExist) {
		return resultRemove(result, root, id, dir)
	} else if err != nil {
		return err
	}
	docsDir := filepath.Join(dir, "docs")
	if err := resultRemove(result, taskRoot, "docs", docsDir); err != nil {
		return err
	}
	link := filepath.Join(t.WorktreePath, ".deardev-docs")
	linkInfo, err := os.Lstat(link)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if linkInfo.Mode()&os.ModeSymlink == 0 {
		return nil
	}
	target, err := os.Readlink(link)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(t.WorktreePath, target)
	}
	target = filepath.Clean(target)
	if target != docsDir {
		return nil
	}
	if !result.DryRun {
		if err := os.Remove(link); err != nil {
			return err
		}
	}
	result.Removed = append(result.Removed, link)
	return nil
}

func resultRemove(result *ipc.GCResponse, root *os.Root, name, path string) error {
	var size int64
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		if !result.DryRun {
			if err := root.Remove(name); err != nil {
				return err
			}
		}
		result.Removed = append(result.Removed, path)
		return nil
	}
	var alreadyCounted map[string]bool
	if result.DryRun {
		alreadyCounted = make(map[string]bool, len(result.Removed))
		for _, removed := range result.Removed {
			alreadyCounted[removed] = true
		}
	}
	err = fs.WalkDir(root.FS(), name, func(current string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if alreadyCounted[filepath.Join(root.Name(), filepath.FromSlash(current))] {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			size += info.Size()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !result.DryRun {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}

	result.Removed = append(result.Removed, path)
	result.ReclaimedBytes += size
	return nil
}

func (o *Orchestrator) runGC(ctx context.Context) {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if o.runtime(ctx).Config.Docs.Retention > 0 {
				if _, err := o.GC(ctx, false); err != nil && ctx.Err() == nil {
					o.logger.Printf("retention GC: %v", err)
				}
			}
			timer.Reset(time.Hour)
		}
	}
}

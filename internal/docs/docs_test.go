package docs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExtractRefs(t *testing.T) {
	text := `
Here is the spec: https://docs.google.com/document/d/1AbCdEf_123-xyz/edit?usp=sharing.
Also check the sheet [metrics](https://docs.google.com/spreadsheets/d/sheetID999/edit#gid=0),
and slides https://docs.google.com/presentation/d/presID888/present).
Drive file: https://drive.google.com/file/d/driveFile111/view?usp=drive_link
Drive open: https://drive.google.com/open?usp=drive_fs&id=driveOpen222,
Rclone path: ` + "`gdrive:Plans/auth-spec.md`" + `, and (gdrive:Specs/api.md).
Duplicates should be ignored:
- https://docs.google.com/document/d/1AbCdEf_123-xyz/preview
- https://drive.google.com/open?id=driveFile111
- gdrive:Plans/auth-spec.md
Unrelated: https://example.com/foo otherremote:bar.md mygdrive:nope.md gdrive://invalid
`

	got := ExtractRefs(text, "gdrive")
	want := []DocRef{
		{
			Kind:   RefGoogleDoc,
			Raw:    "https://docs.google.com/document/d/1AbCdEf_123-xyz/edit?usp=sharing",
			FileID: "1AbCdEf_123-xyz",
		},
		{
			Kind:   RefGoogleDoc,
			Raw:    "https://docs.google.com/spreadsheets/d/sheetID999/edit#gid=0",
			FileID: "sheetID999",
		},
		{
			Kind:   RefGoogleDoc,
			Raw:    "https://docs.google.com/presentation/d/presID888/present",
			FileID: "presID888",
		},
		{
			Kind:   RefGoogleDriveFile,
			Raw:    "https://drive.google.com/file/d/driveFile111/view?usp=drive_link",
			FileID: "driveFile111",
		},
		{
			Kind:   RefGoogleDriveFile,
			Raw:    "https://drive.google.com/open?usp=drive_fs&id=driveOpen222",
			FileID: "driveOpen222",
		},
		{
			Kind:       RefRclonePath,
			Raw:        "gdrive:Plans/auth-spec.md",
			RemotePath: "gdrive:Plans/auth-spec.md",
		},
		{
			Kind:       RefRclonePath,
			Raw:        "gdrive:Specs/api.md",
			RemotePath: "gdrive:Specs/api.md",
		},
	}

	if len(got) != len(want) {
		t.Fatalf("ExtractRefs count = %d, want %d\ngot: %#v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("ref[%d] = %#v, want %#v", i, got[i], want[i])
		}
	}
}

func TestExtractRefs_OrderPreservedWithRcloneFirst(t *testing.T) {
	text := "First [rclone] gdrive:first.md] then https://docs.google.com/document/d/doc2/edit"
	got := ExtractRefs(text, "gdrive:")
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2: %#v", len(got), got)
	}
	if got[0].Kind != RefRclonePath || got[0].RemotePath != "gdrive:first.md" {
		t.Errorf("first ref = %#v", got[0])
	}
	if got[1].Kind != RefGoogleDoc || got[1].FileID != "doc2" {
		t.Errorf("second ref = %#v", got[1])
	}
}

func TestExtractRefs_EmptyRemoteSkipsRclone(t *testing.T) {
	text := "gdrive:foo.md https://docs.google.com/document/d/doc1/edit"
	got := ExtractRefs(text, "")
	if len(got) != 1 || got[0].FileID != "doc1" {
		t.Fatalf("got %#v, want only doc1", got)
	}
}

type fakeCall struct {
	name string
	args []string
}

type fakeRunner struct {
	calls []fakeCall
	fn    func(ctx context.Context, name string, args ...string) ([]byte, []byte, error)
}

func (f *fakeRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	cp := append([]string(nil), args...)
	f.calls = append(f.calls, fakeCall{name: name, args: cp})
	return f.fn(ctx, name, args...)
}

func TestFetcher_FetchAllAndCollisions(t *testing.T) {
	fetcher := NewFetcher("", "", "")
	if fetcher.rcloneBin != "rclone" || fetcher.gdriveRemote != "gdrive" || fetcher.exportFormat != "md,xlsx,pptx,svg" {
		t.Fatalf("unexpected defaults: %+v", fetcher)
	}

	runner := &fakeRunner{
		fn: func(_ context.Context, name string, args ...string) ([]byte, []byte, error) {
			var outDir string
			switch args[0] {
			case "backend":
				// backend copyid --drive-export-formats <fmt> -- gdrive: <fileID> <tempSubDir>/
				outDir = args[7]
				if !strings.HasSuffix(outDir, "/") {
					return nil, []byte("dest dir must end with /"), errors.New("missing trailing slash")
				}
				// Both Google Docs export as "spec.md" to trigger collision!
				if err := os.WriteFile(filepath.Join(outDir, "spec.md"), []byte("content-"+args[6]), 0o644); err != nil {
					return nil, nil, err
				}
			case "copy":
				// copy --drive-export-formats <fmt> -- <remotePath> <tempSubDir>
				outDir = args[5]
				if err := os.WriteFile(filepath.Join(outDir, "notes.txt"), []byte("rclone-notes"), 0o644); err != nil {
					return nil, nil, err
				}
			default:
				return nil, []byte("unexpected command"), errors.New("unexpected")
			}
			return nil, nil, nil
		},
	}
	fetcher.SetRunner(runner)

	refs := []DocRef{
		{
			Kind:   RefGoogleDoc,
			Raw:    "https://docs.google.com/document/d/1234567890abcdef/edit",
			FileID: "1234567890abcdef",
		},
		{
			Kind:   RefGoogleDriveFile,
			Raw:    "https://drive.google.com/file/d/abcdef1234567890/view",
			FileID: "abcdef1234567890",
		},
		{
			Kind:       RefRclonePath,
			Raw:        "gdrive:Plans/notes.txt",
			RemotePath: "gdrive:Plans/notes.txt",
		},
	}

	destDir := filepath.Join(t.TempDir(), "docs")
	docs, err := fetcher.FetchAll(context.Background(), refs, destDir)
	if err != nil {
		t.Fatalf("FetchAll error: %v", err)
	}
	if len(docs) != 3 {
		t.Fatalf("len(docs) = %d, want 3", len(docs))
	}

	if docs[0].RelName != "spec.md" {
		t.Errorf("docs[0].RelName = %q, want spec.md", docs[0].RelName)
	}
	if docs[1].RelName != "abcdef12-spec.md" {
		t.Errorf("docs[1].RelName = %q, want abcdef12-spec.md", docs[1].RelName)
	}
	if docs[2].RelName != "notes.txt" {
		t.Errorf("docs[2].RelName = %q, want notes.txt", docs[2].RelName)
	}

	for _, d := range docs {
		if _, err := os.Stat(d.LocalPath); err != nil {
			t.Errorf("expected local file %s to exist: %v", d.LocalPath, err)
		}
		if d.SizeBytes <= 0 {
			t.Errorf("expected positive SizeBytes for %s, got %d", d.RelName, d.SizeBytes)
		}
	}

	// Ensure temp subdirs were cleaned up.
	entries, err := os.ReadDir(destDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 {
		t.Errorf("expected exactly 3 files in destDir, got %d", len(entries))
	}

	// Verify exact rclone CLI invocations.
	if len(runner.calls) != 3 {
		t.Fatalf("calls = %d, want 3", len(runner.calls))
	}
	wantCall0 := []string{"backend", "copyid", "--drive-export-formats", "md,xlsx,pptx,svg", "--", "gdrive:", "1234567890abcdef"}
	for i, w := range wantCall0 {
		if runner.calls[0].args[i] != w {
			t.Errorf("call[0].args[%d] = %q, want %q", i, runner.calls[0].args[i], w)
		}
	}
	if !strings.HasSuffix(runner.calls[0].args[7], "/") {
		t.Errorf("copyid destination must end with '/': %v", runner.calls[0].args)
	}
	if runner.calls[2].args[0] != "copy" || runner.calls[2].args[4] != "gdrive:Plans/notes.txt" {
		t.Errorf("unexpected rclone copy args: %v", runner.calls[2].args)
	}
}

func TestFetcher_PullSingle(t *testing.T) {
	makeFetcher := func(filename, content string) *Fetcher {
		f := NewFetcher("rclone", "workdrive", "txt")
		f.SetRunner(&fakeRunner{
			fn: func(_ context.Context, _ string, args ...string) ([]byte, []byte, error) {
				var outDir string
				if args[0] == "backend" {
					outDir = args[7]
				} else {
					outDir = args[5]
				}
				return nil, nil, os.WriteFile(filepath.Join(outDir, filename), []byte(content), 0o644)
			},
		})
		return f
	}

	t.Run("explicit output file path", func(t *testing.T) {
		f := makeFetcher("design.txt", "hello design")
		out := filepath.Join(t.TempDir(), "nested", "custom.txt")
		got, err := f.PullSingle(context.Background(), "https://docs.google.com/document/d/docXYZ/edit", out)
		if err != nil {
			t.Fatalf("PullSingle error: %v", err)
		}
		if got != out {
			t.Fatalf("got %q, want %q", got, out)
		}
		data, err := os.ReadFile(got)
		if err != nil || string(data) != "hello design" {
			t.Fatalf("read back = %q, %v", data, err)
		}
	})

	t.Run("existing directory output path", func(t *testing.T) {
		f := makeFetcher("auth-spec.md", "auth spec")
		dir := t.TempDir()
		got, err := f.PullSingle(context.Background(), "workdrive:Plans/auth-spec.md", dir)
		if err != nil {
			t.Fatalf("PullSingle error: %v", err)
		}
		want := filepath.Join(dir, "auth-spec.md")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		data, err := os.ReadFile(got)
		if err != nil || string(data) != "auth spec" {
			t.Fatalf("read back = %q, %v", data, err)
		}
	})

	t.Run("empty output path uses cwd", func(t *testing.T) {
		cwdDir := t.TempDir()
		t.Chdir(cwdDir)

		f := makeFetcher("exported.txt", "cwd content")
		got, err := f.PullSingle(context.Background(), "https://drive.google.com/file/d/file99/view", "")
		if err != nil {
			t.Fatalf("PullSingle error: %v", err)
		}
		if filepath.Base(got) != "exported.txt" {
			t.Fatalf("got %q, want basename exported.txt", got)
		}
		data, err := os.ReadFile(filepath.Join(cwdDir, "exported.txt"))
		if err != nil || string(data) != "cwd content" {
			t.Fatalf("read back = %q, %v", data, err)
		}
	})

	t.Run("invalid reference", func(t *testing.T) {
		f := makeFetcher("x", "y")
		if _, err := f.PullSingle(context.Background(), "not a valid doc ref", ""); err == nil {
			t.Fatal("expected error for invalid input")
		}
	})
}

func TestFetcher_ErrorPropagatesStderr(t *testing.T) {
	f := NewFetcher("", "", "")
	f.SetRunner(&fakeRunner{
		fn: func(_ context.Context, _ string, _ ...string) ([]byte, []byte, error) {
			return nil, []byte("permission denied on drive"), errors.New("exit status 1")
		},
	})
	_, err := f.FetchAll(context.Background(), []DocRef{{
		Kind:   RefGoogleDoc,
		Raw:    "https://docs.google.com/document/d/abc/edit",
		FileID: "abc",
	}}, t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "permission denied on drive") {
		t.Fatalf("expected stderr in error, got %v", err)
	}
}

func TestWriteManifest(t *testing.T) {
	dir := t.TempDir()
	docs := []DownloadedDoc{
		{
			Source:    "https://docs.google.com/document/d/abc/edit",
			Kind:      string(RefGoogleDoc),
			LocalPath: filepath.Join(dir, "spec.md"),
			RelName:   "spec.md",
			SizeBytes: 1234,
		},
		{
			Source:    "gdrive:Plans/auth.md",
			Kind:      string(RefRclonePath),
			LocalPath: filepath.Join(dir, "auth.md"),
			RelName:   "auth.md",
			SizeBytes: 567,
		},
	}

	manifestPath, err := WriteManifest(dir, docs)
	if err != nil {
		t.Fatalf("WriteManifest error: %v", err)
	}
	if filepath.Base(manifestPath) != "CONTEXT_MANIFEST.md" {
		t.Fatalf("unexpected manifest filename: %s", manifestPath)
	}

	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	content := string(raw)
	for _, needle := range []string{
		"Context Documents Manifest",
		"spec.md",
		"https://docs.google.com/document/d/abc/edit",
		"1234",
		"gdrive:Plans/auth.md",
		"567",
	} {
		if !strings.Contains(content, needle) {
			t.Errorf("manifest missing %q:\n%s", needle, content)
		}
	}
}

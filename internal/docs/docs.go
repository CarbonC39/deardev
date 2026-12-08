package docs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// RefKind identifies the source type of an extracted document reference.
type RefKind string

const (
	RefGoogleDoc       RefKind = "google_doc"
	RefGoogleDriveFile RefKind = "google_drive_file"
	RefRclonePath      RefKind = "rclone_path"
)

// DocRef represents a unique document reference extracted from text.
type DocRef struct {
	Kind       RefKind
	Raw        string
	FileID     string
	RemotePath string
}

// DownloadedDoc describes a document fetched to local disk.
type DownloadedDoc struct {
	Source    string
	Kind      string
	LocalPath string
	RelName   string
	SizeBytes int64
}

// CmdRunner executes external commands (injectable for testing).
type CmdRunner interface {
	Run(ctx context.Context, name string, args ...string) (stdout, stderr []byte, err error)
}

type execRunner struct{}

func (execRunner) Run(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

var (
	googleDocsURLRe = regexp.MustCompile(`https?://docs\.google\.com/(?:document|spreadsheets|presentation)/(?:u/\d+/)?d/([A-Za-z0-9_-]+)(?:/[^\s<>"'\)\]` + "`" + `]*)?`)
	driveFileURLRe  = regexp.MustCompile(`https?://drive\.google\.com/file/(?:u/\d+/)?d/([A-Za-z0-9_-]+)(?:/[^\s<>"'\)\]` + "`" + `]*)?`)
	driveOpenURLRe  = regexp.MustCompile(`https?://drive\.google\.com/open\?[^\s<>"'\)\]` + "`" + `]+`)
)

type matchedRef struct {
	pos int
	ref DocRef
}

// ExtractRefs extracts unique document references from text in order of appearance.
func ExtractRefs(text string, gdriveRemote string) []DocRef {
	var matches []matchedRef

	for _, loc := range googleDocsURLRe.FindAllStringSubmatchIndex(text, -1) {
		raw := trimTrailingPunct(text[loc[0]:loc[1]])
		fileID := text[loc[2]:loc[3]]
		// Skip published web URLs (/d/e/2PACX-.../pub) which are not Drive file IDs.
		if fileID == "e" && strings.Contains(raw, "/d/e/") {
			continue
		}
		matches = append(matches, matchedRef{
			pos: loc[0],
			ref: DocRef{
				Kind:   RefGoogleDoc,
				Raw:    raw,
				FileID: fileID,
			},
		})
	}

	for _, loc := range driveFileURLRe.FindAllStringSubmatchIndex(text, -1) {
		raw := trimTrailingPunct(text[loc[0]:loc[1]])
		fileID := text[loc[2]:loc[3]]
		matches = append(matches, matchedRef{
			pos: loc[0],
			ref: DocRef{
				Kind:   RefGoogleDriveFile,
				Raw:    raw,
				FileID: fileID,
			},
		})
	}

	for _, loc := range driveOpenURLRe.FindAllStringIndex(text, -1) {
		raw := trimTrailingPunct(text[loc[0]:loc[1]])
		parsed, err := url.Parse(raw)
		if err != nil {
			continue
		}
		fileID := parsed.Query().Get("id")
		if fileID == "" {
			continue
		}
		matches = append(matches, matchedRef{
			pos: loc[0],
			ref: DocRef{
				Kind:   RefGoogleDriveFile,
				Raw:    raw,
				FileID: fileID,
			},
		})
	}

	remote := strings.TrimSuffix(strings.TrimSpace(gdriveRemote), ":")
	if remote != "" {
		pattern := fmt.Sprintf(`(?:^|[\s(\["'`+"`"+`<])(%s:[^\s<>"']+)`, regexp.QuoteMeta(remote))
		rcloneRe := regexp.MustCompile(pattern)
		for _, loc := range rcloneRe.FindAllStringSubmatchIndex(text, -1) {
			remotePath := trimTrailingPunct(text[loc[2]:loc[3]])
			// Ensure there is an actual path after "<remote>:" and it isn't a URL scheme.
			afterColon := strings.TrimPrefix(remotePath, remote+":")
			if afterColon == "" || strings.HasPrefix(afterColon, "//") {
				continue
			}
			matches = append(matches, matchedRef{
				pos: loc[2],
				ref: DocRef{
					Kind:       RefRclonePath,
					Raw:        remotePath,
					RemotePath: remotePath,
				},
			})
		}
	}

	sort.SliceStable(matches, func(i, j int) bool {
		return matches[i].pos < matches[j].pos
	})

	seenFileIDs := make(map[string]struct{})
	seenRemotePaths := make(map[string]struct{})
	var result []DocRef

	for _, m := range matches {
		switch m.ref.Kind {
		case RefGoogleDoc, RefGoogleDriveFile:
			if m.ref.FileID == "" {
				continue
			}
			if _, ok := seenFileIDs[m.ref.FileID]; ok {
				continue
			}
			seenFileIDs[m.ref.FileID] = struct{}{}
			result = append(result, m.ref)
		case RefRclonePath:
			if m.ref.RemotePath == "" {
				continue
			}
			if _, ok := seenRemotePaths[m.ref.RemotePath]; ok {
				continue
			}
			seenRemotePaths[m.ref.RemotePath] = struct{}{}
			result = append(result, m.ref)
		}
	}

	return result
}

func trimTrailingPunct(s string) string {
	return strings.TrimRight(s, "),.`]:;!?\"'")
}

// Fetcher downloads Google Docs, Drive files, and rclone paths via rclone.
type Fetcher struct {
	rcloneBin    string
	gdriveRemote string
	exportFormat string
	runner       CmdRunner
}

// NewFetcher constructs a Fetcher with defaults ("rclone", "gdrive", "md") for empty arguments.
func NewFetcher(rcloneBin, gdriveRemote, exportFormat string) *Fetcher {
	if strings.TrimSpace(rcloneBin) == "" {
		rcloneBin = "rclone"
	}
	gdriveRemote = strings.TrimSuffix(strings.TrimSpace(gdriveRemote), ":")
	if gdriveRemote == "" {
		gdriveRemote = "gdrive"
	}
	if strings.TrimSpace(exportFormat) == "" {
		exportFormat = "md,xlsx,pptx,svg"
	}
	return &Fetcher{
		rcloneBin:    rcloneBin,
		gdriveRemote: gdriveRemote,
		exportFormat: exportFormat,
		runner:       execRunner{},
	}
}

// SetRunner overrides the command executor (primarily for unit tests).
func (f *Fetcher) SetRunner(r CmdRunner) {
	if r != nil {
		f.runner = r
	}
}

// FetchAll downloads all refs into destDir, returning metadata for each local file.
func (f *Fetcher) FetchAll(ctx context.Context, refs []DocRef, destDir string) ([]DownloadedDoc, error) {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return nil, fmt.Errorf("create docs destination directory %s: %w", destDir, err)
	}

	var downloaded []DownloadedDoc
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("fetch cancelled: %w", err)
		}
		docs, err := f.fetchOne(ctx, ref, destDir)
		if err != nil {
			return nil, err
		}
		downloaded = append(downloaded, docs...)
	}
	return downloaded, nil
}

func (f *Fetcher) fetchOne(ctx context.Context, ref DocRef, destDir string) ([]DownloadedDoc, error) {
	tempSubDir, err := os.MkdirTemp(destDir, ".fetch-*")
	if err != nil {
		return nil, fmt.Errorf("create temp fetch dir in %s: %w", destDir, err)
	}
	defer os.RemoveAll(tempSubDir)

	var args []string
	var source string
	switch ref.Kind {
	case RefGoogleDoc, RefGoogleDriveFile:
		source = ref.Raw
		if source == "" {
			source = ref.FileID
		}
		// rclone backend copyid delegates to copyto: destination MUST end with '/'
		// to copy into a directory, and '--' guards against file IDs starting with '-'.
		destDirSlash := strings.TrimRight(tempSubDir, string(filepath.Separator)) + "/"
		args = []string{
			"backend", "copyid",
			"--drive-export-formats", f.exportFormat,
			"--",
			f.gdriveRemote + ":",
			ref.FileID,
			destDirSlash,
		}
	case RefRclonePath:
		source = ref.Raw
		if source == "" {
			source = ref.RemotePath
		}
		args = []string{
			"copy",
			"--drive-export-formats", f.exportFormat,
			"--",
			ref.RemotePath,
			tempSubDir,
		}
	default:
		return nil, fmt.Errorf("unsupported doc ref kind %q", ref.Kind)
	}

	_, stderr, err := f.runner.Run(ctx, f.rcloneBin, args...)
	if err != nil {
		errMsg := strings.TrimSpace(string(stderr))
		if errMsg != "" {
			return nil, fmt.Errorf("fetch %s via %s: %w: %s", source, f.rcloneBin, err, errMsg)
		}
		return nil, fmt.Errorf("fetch %s via %s: %w", source, f.rcloneBin, err)
	}

	var files []string
	err = filepath.WalkDir(tempSubDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan fetched files for %s: %w", source, err)
	}
	sort.Strings(files)

	if len(files) == 0 {
		return nil, fmt.Errorf("fetch %s: no files produced", source)
	}

	prefix := collisionPrefix(ref)
	var results []DownloadedDoc
	for _, srcPath := range files {
		rel, err := filepath.Rel(tempSubDir, srcPath)
		if err != nil {
			return nil, fmt.Errorf("compute relative path for %s: %w", srcPath, err)
		}

		dstPath, err := uniqueDestPath(destDir, rel, prefix)
		if err != nil {
			return nil, fmt.Errorf("resolve destination path for %s: %w", rel, err)
		}

		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return nil, fmt.Errorf("create destination parent for %s: %w", dstPath, err)
		}

		if err := moveFile(srcPath, dstPath); err != nil {
			return nil, fmt.Errorf("move fetched file to %s: %w", dstPath, err)
		}

		info, err := os.Stat(dstPath)
		if err != nil {
			return nil, fmt.Errorf("stat downloaded file %s: %w", dstPath, err)
		}

		finalRel, err := filepath.Rel(destDir, dstPath)
		if err != nil {
			finalRel = filepath.Base(dstPath)
		}

		results = append(results, DownloadedDoc{
			Source:    source,
			Kind:      string(ref.Kind),
			LocalPath: dstPath,
			RelName:   filepath.ToSlash(finalRel),
			SizeBytes: info.Size(),
		})
	}

	return results, nil
}

func collisionPrefix(ref DocRef) string {
	switch ref.Kind {
	case RefGoogleDoc, RefGoogleDriveFile:
		if len(ref.FileID) > 8 {
			return ref.FileID[:8]
		}
		if ref.FileID != "" {
			return ref.FileID
		}
	}
	sum := sha256.Sum256([]byte(ref.RemotePath + "|" + ref.Raw))
	return hex.EncodeToString(sum[:4])
}

func uniqueDestPath(destDir, rel, prefix string) (string, error) {
	candidate := filepath.Join(destDir, rel)
	if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
		return candidate, nil
	} else if err != nil {
		return "", err
	}

	dir := filepath.Dir(rel)
	base := filepath.Base(rel)
	prefixedRel := filepath.Join(dir, prefix+"-"+base)
	candidate = filepath.Join(destDir, prefixedRel)
	if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
		return candidate, nil
	} else if err != nil {
		return "", err
	}

	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	for i := 1; ; i++ {
		numbered := fmt.Sprintf("%s-%s-%d%s", prefix, stem, i, ext)
		candidate = filepath.Join(destDir, dir, numbered)
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			return candidate, nil
		} else if err != nil {
			return "", err
		}
	}
}

// PullSingle parses a single URL or rclone path, downloads it, and writes it to outPath.
func (f *Fetcher) PullSingle(ctx context.Context, input string, outPath string) (string, error) {
	refs := ExtractRefs(input, f.gdriveRemote)
	if len(refs) == 0 {
		return "", fmt.Errorf("no valid document reference found in %q", input)
	}

	tmpDir, err := os.MkdirTemp("", "deardev-doc-pull-*")
	if err != nil {
		return "", fmt.Errorf("create temp pull dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	docs, err := f.FetchAll(ctx, refs[:1], tmpDir)
	if err != nil {
		return "", err
	}
	if len(docs) == 0 {
		return "", fmt.Errorf("no files downloaded for %q", input)
	}

	src := docs[0]
	var target string
	if strings.TrimSpace(outPath) == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("determine working directory: %w", err)
		}
		target = filepath.Join(cwd, filepath.Base(src.LocalPath))
	} else {
		if strings.HasSuffix(outPath, string(filepath.Separator)) {
			if err := os.MkdirAll(outPath, 0o755); err != nil {
				return "", fmt.Errorf("create output directory %s: %w", outPath, err)
			}
			target = filepath.Join(outPath, filepath.Base(src.LocalPath))
		} else {
			info, err := os.Stat(outPath)
			if err == nil && info.IsDir() {
				target = filepath.Join(outPath, filepath.Base(src.LocalPath))
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("inspect output path %s: %w", outPath, err)
			} else {
				if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
					return "", fmt.Errorf("create output parent directory for %s: %w", outPath, err)
				}
				target = outPath
			}
		}
	}

	if err := moveFile(src.LocalPath, target); err != nil {
		return "", fmt.Errorf("write output file %s: %w", target, err)
	}

	return target, nil
}

func moveFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}

	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(dst)
		return err
	}
	return os.Remove(src)
}

// WriteManifest writes CONTEXT_MANIFEST.md in destDir describing all downloaded docs.
func WriteManifest(destDir string, docs []DownloadedDoc) (string, error) {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", fmt.Errorf("create manifest directory %s: %w", destDir, err)
	}

	manifestPath := filepath.Join(destDir, "CONTEXT_MANIFEST.md")
	var buf strings.Builder
	buf.WriteString("# Context Documents Manifest\n\n")
	if len(docs) == 0 {
		buf.WriteString("No reference documents were downloaded.\n")
	} else {
		fmt.Fprintf(&buf, "Total documents: %d\n\n", len(docs))
		buf.WriteString("| Filename | Relative Path | Source | Size (Bytes) |\n")
		buf.WriteString("| --- | --- | --- | ---: |\n")
		for _, doc := range docs {
			filename := filepath.Base(doc.LocalPath)
			if filename == "." || filename == "" {
				filename = filepath.Base(doc.RelName)
			}
			relName := doc.RelName
			if relName == "" {
				relName = filename
			}
			fmt.Fprintf(
				&buf,
				"| %s | %s | %s | %d |\n",
				escapeMarkdownCell(filename),
				escapeMarkdownCell(relName),
				escapeMarkdownCell(doc.Source),
				doc.SizeBytes,
			)
		}
	}

	if err := os.WriteFile(manifestPath, []byte(buf.String()), 0o644); err != nil {
		return "", fmt.Errorf("write manifest %s: %w", manifestPath, err)
	}
	return manifestPath, nil
}

func escapeMarkdownCell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/fsnotify/fsnotify"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
)

type fileWatcher struct {
	wg sync.WaitGroup
	w  *fsnotify.Watcher
}

func newFileWatcher(file string) (*fileWatcher, error) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if err := w.Add(filepath.Dir(file)); err != nil {
		return nil, err
	}
	return &fileWatcher{
		w: w,
	}, nil
}

func (fw *fileWatcher) load(_ context.Context) error {
	newData, err := readFileContent(*configFileName)
	if err != nil {
		return fmt.Errorf("cannot read file: %s content, err: %w", *configFileName, err)
	}
	if err := writeNewContent(newData); err != nil {
		return fmt.Errorf("cannot write content to file: %s, err: %w", *configFileDst, err)
	}
	return nil
}

func (fw *fileWatcher) start(ctx context.Context, updates chan struct{}) {
	logger.Infof("starting file watcher")
	var prevContent []byte
	update := func(fileName string) error {
		newData, err := readFileContent(fileName)
		if err != nil {
			return fmt.Errorf("cannot read file: %s content, err: %w", fileName, err)
		}
		if bytes.Equal(prevContent, newData) {
			logger.Infof("files the same, nothing to do")
			return errNotModified
		}
		if err := writeNewContent(newData); err != nil {
			return fmt.Errorf("cannot write content to file: %s, err: %w", *configFileDst, err)
		}
		prevContent = newData
		contentHashes.observe("main", hashBytes(newData))
		select {
		case updates <- struct{}{}:
		default:

		}
		return nil
	}
	if err := update(*configFileName); err != nil {
		logger.Errorf("cannot update file on init: %v", err)
	}
	fw.wg.Add(1)
	go func() {
		defer fw.wg.Done()
		var t time.Ticker
		if *resyncInterval > 0 {
			t = *time.NewTicker(*resyncInterval)
			defer t.Stop()
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := update(*configFileName); err != nil {
					logger.Errorf("cannot update file at force resync :%s", err)
					contentUpdateErrorsTotal.Inc()
					continue
				}
			case event := <-fw.w.Events:
				if event.Name != *configFileName {
					logger.Infof("file name not match: %s", event.Name)
					continue
				}
				logger.Infof("changed: %s, %s", event.Name, event.Op.String())
				if err := update(*configFileName); err != nil {
					logger.Errorf("cannot update file :%s", err)
					contentUpdateErrorsTotal.Inc()
					continue
				}
			}
		}
	}()
}

func (fw *fileWatcher) close() {
	fw.wg.Wait()
}

func readFileContent(src string) ([]byte, error) {
	return os.ReadFile(src)
}

type dirPair struct {
	src          string
	target       string // empty means reload-only, no copy
	manifestPath string
}

// sync atomically replaces p.target with the decompressed contents of p.src.
// All new content is first written to a sibling temp directory; the target is
// swapped in a single rename so readers never observe a partial state.
func (p *dirPair) sync() error {
	if p.manifestPath != "" {
		if err := validateDirGeneration(p.src, p.manifestPath); err != nil {
			return err
		}
	}
	if p.target == "" {
		return nil
	}
	tmpDir := p.target + ".new"
	if err := os.RemoveAll(tmpDir); err != nil {
		return fmt.Errorf("cannot clean temp dir %s: %w", tmpDir, err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return fmt.Errorf("cannot create temp dir %s: %w", tmpDir, err)
	}
	srcEntries, err := os.ReadDir(p.src)
	if err != nil {
		return fmt.Errorf("cannot read source dir %s: %w", p.src, err)
	}
	srcNames := sets.New[string]()
	for _, e := range srcEntries {
		if e.IsDir() || strings.HasPrefix(e.Name(), "..") || e.Name() == filepath.Base(p.manifestPath) {
			continue
		}
		srcNames.Insert(e.Name())
		srcFile := filepath.Join(p.src, e.Name())
		data, err := os.ReadFile(srcFile)
		if err != nil {
			return fmt.Errorf("cannot read %s: %w", srcFile, err)
		}
		data, err = maybeDecompress(data)
		if err != nil {
			return fmt.Errorf("cannot decompress %s: %w", srcFile, err)
		}
		if err := os.WriteFile(filepath.Join(tmpDir, e.Name()), data, 0644); err != nil {
			return fmt.Errorf("cannot write %s: %w", filepath.Join(tmpDir, e.Name()), err)
		}
	}
	logger.Infof("syncing %d files from %s to %s", srcNames.Len(), p.src, p.target)
	// Atomically replace the target directory.
	oldDir := p.target + ".old"
	_ = os.RemoveAll(oldDir)
	if err := os.Rename(p.target, oldDir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("cannot back up target dir %s: %w", p.target, err)
	}
	if err := os.Rename(tmpDir, p.target); err != nil {
		_ = os.Rename(oldDir, p.target) // best-effort restore
		return fmt.Errorf("cannot swap temp dir to target %s: %w", p.target, err)
	}
	_ = os.RemoveAll(oldDir)
	return nil
}

var errDirGenerationMismatch = errors.New("projected files do not match generation manifest")

var (
	generationWaitInterval = time.Second
	generationWaitTimeout  = 80 * time.Second
)

type dirGenerationManifest struct {
	Generation  string `json:"generation"`
	BucketCount int    `json:"bucketCount"`
	Files       []struct {
		Name   string `json:"name"`
		SHA256 string `json:"sha256"`
	} `json:"files"`
}

func validateDirGeneration(src, manifestPath string) error {
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return fmt.Errorf("%w: cannot read %s: %v", errDirGenerationMismatch, manifestPath, err)
	}
	var manifest dirGenerationManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return fmt.Errorf("%w: cannot parse %s: %v", errDirGenerationMismatch, manifestPath, err)
	}
	if manifest.Generation == "" || manifest.BucketCount < 1 {
		return fmt.Errorf("%w: invalid generation=%q or bucketCount=%d", errDirGenerationMismatch, manifest.Generation, manifest.BucketCount)
	}
	expected := make(map[string]string, len(manifest.Files))
	for _, f := range manifest.Files {
		if _, ok := expected[f.Name]; ok {
			return fmt.Errorf("%w: duplicate file=%s in generation=%s", errDirGenerationMismatch, f.Name, manifest.Generation)
		}
		expected[f.Name] = f.SHA256
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return fmt.Errorf("%w: cannot read source directory=%s: %v", errDirGenerationMismatch, src, err)
	}
	actual := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), "..") || entry.Name() == filepath.Base(manifestPath) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			return fmt.Errorf("%w: cannot read projected file=%s: %v", errDirGenerationMismatch, entry.Name(), err)
		}
		actual[entry.Name()] = fmt.Sprintf("%x", sha256.Sum256(data))
	}
	if len(actual) != len(expected) {
		return fmt.Errorf("%w: generation=%s has %d files, projected directory has %d", errDirGenerationMismatch, manifest.Generation, len(expected), len(actual))
	}
	for name, expectedHash := range expected {
		actualHash, ok := actual[name]
		if !ok || actualHash != expectedHash {
			return fmt.Errorf("%w: file=%s does not match generation=%s", errDirGenerationMismatch, name, manifest.Generation)
		}
	}
	return nil
}

func readDirGenerationID(manifestPath string) (string, error) {
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return "", err
	}
	var manifest dirGenerationManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return "", err
	}
	if manifest.Generation == "" {
		return "", errors.New("generation is empty")
	}
	return manifest.Generation, nil
}

func syncDirPairOnInit(ctx context.Context, p *dirPair) error {
	return wait.PollUntilContextTimeout(ctx, generationWaitInterval, generationWaitTimeout, true, func(_ context.Context) (bool, error) {
		if err := p.sync(); err != nil {
			if errors.Is(err, errDirGenerationMismatch) {
				logger.Infof("waiting for complete rule generation in %s: %s", p.src, err)
				return false, nil
			}
			return false, err
		}
		return true, nil
	})
}

type dirWatcher struct {
	pairs []dirPair
	wg    sync.WaitGroup
	w     *fsnotify.Watcher
}

// newDirWatchers watches dirs; targetDirs is paired by index with dirs (dirs[i] → targetDirs[i]).
// If non-empty, targetDirs must have the same length as dirs. A watched dir with no
// corresponding target only triggers a reload on change.
func newDirWatchers(dirs []string, targetDirs []string) (*dirWatcher, error) {
	return newDirWatchersWithManifest(dirs, targetDirs, "")
}

func newDirWatchersWithManifest(dirs []string, targetDirs []string, manifestPath string) (*dirWatcher, error) {
	if err := validateTargetDirCount(len(targetDirs), len(dirs)); err != nil {
		return nil, err
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("cannot create new dir watcher: %w", err)
	}
	dw := &dirWatcher{w: w, pairs: make([]dirPair, 0, len(dirs))}
	manifestDir := filepath.Clean(filepath.Dir(manifestPath))
	manifestMatched := manifestPath == ""
	for i, dir := range dirs {
		logger.Infof("starting watcher for dir: %s", dir)
		if err := w.Add(dir); err != nil {
			return nil, fmt.Errorf("cannot add dir: %s to watcher: %w", dir, err)
		}
		var target string
		if len(targetDirs) > 0 {
			target = targetDirs[i]
		}
		pair := dirPair{src: dir, target: target}
		if manifestDir == filepath.Clean(dir) {
			pair.manifestPath = manifestPath
			manifestMatched = true
		}
		dw.pairs = append(dw.pairs, pair)
	}
	if !manifestMatched {
		_ = w.Close()
		return nil, fmt.Errorf("generation manifest=%s is not inside any watched directory", manifestPath)
	}
	return dw, nil
}

func (dw *dirWatcher) sourceDirForEvent(eventName string) string {
	sourceDir := ""
	for _, p := range dw.pairs {
		if (eventName == p.src || strings.HasPrefix(eventName, p.src+string(os.PathSeparator))) && len(p.src) > len(sourceDir) {
			sourceDir = p.src
		}
	}
	if sourceDir != "" {
		return sourceDir
	}
	return filepath.Dir(eventName)
}

func (dw *dirWatcher) start(ctx context.Context, updates chan struct{}) {
	dw.wg.Add(1)
	filesContentHashPath := map[string][]byte{}
	syncedGenerations := map[string]string{}
	dirHash := sha256.New()
	fHash := sha256.New()

	// Returns the content hash of visible top-level files and whether it differs
	// from the cache. Projected volume timestamps and symlink targets are not
	// part of a rule generation's identity.
	updateCache := func(eventPath string) ([]byte, bool, error) {
		dirHash.Reset()
		entries, err := os.ReadDir(eventPath)
		if err != nil {
			return nil, false, fmt.Errorf("cannot read directory for path: %s, err: %w", eventPath, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || strings.HasPrefix(entry.Name(), "..") {
				continue
			}
			path := filepath.Join(eventPath, entry.Name())
			f, err := os.Stat(path)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, false, fmt.Errorf("cannot check file stat for path: %s, err: %w", path, err)
			}
			if f.IsDir() {
				continue
			}
			newData, err := readFileContent(path)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, false, fmt.Errorf("cannot read file content for path: %s, err: %w", path, err)
			}
			dirHash.Write([]byte(entry.Name())) // nolint:errcheck
			dirHash.Write(newData)              // nolint:errcheck

			fHash.Reset()
			fHash.Write(newData) // nolint:errcheck
			newFileHash := fHash.Sum(nil)
			prevFileHash := filesContentHashPath[path]
			if bytes.Equal(prevFileHash, newFileHash) {
				continue
			}
			filesContentHashPath[path] = newFileHash
			logger.Infof("update needed file for path: %s", path)
		}

		newHash := dirHash.Sum(nil)
		prevHash := filesContentHashPath[eventPath]
		if bytes.Equal(prevHash, newHash) {
			return newHash, false, nil
		}
		logger.Infof("base dir: %s hash not the same, update needed", eventPath)
		return newHash, true, nil
	}
	syncedOnStart := false
	for _, p := range dw.pairs {
		newHash, _, err := updateCache(p.src)
		if err != nil {
			logger.Errorf("cannot update dir cache during start: %s", err)
		}
		if err := p.sync(); err != nil {
			logger.Errorf("cannot copy dir %s to target on start: %s", p.src, err)
			continue
		}
		if newHash != nil {
			filesContentHashPath[p.src] = newHash
		}
		if p.manifestPath != "" {
			if generation, err := readDirGenerationID(p.manifestPath); err == nil {
				syncedGenerations[p.src] = generation
			}
		}
		syncedOnStart = true
	}
	triggerReload := func() {
		select {
		case updates <- struct{}{}:
		default:
		}
	}
	go func() {
		defer dw.wg.Done()
		if syncedOnStart {
			// Reload here to catch changes between container start and initial sync
			logger.Infof("triggering reload after initial sync")
			triggerReload()
		}
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-dw.w.Events:
				baseDir := dw.sourceDirForEvent(event.Name)
				logger.Infof("dir update: base dir: %s", baseDir)
				newHash, reloadNeeded, err := updateCache(baseDir)
				if err != nil {
					logger.Errorf("cannot update dir watch cache: %s", err)
					continue
				}
				var pair *dirPair
				for i := range dw.pairs {
					if dw.pairs[i].src == baseDir {
						pair = &dw.pairs[i]
						break
					}
				}
				generation := ""
				if pair != nil && pair.manifestPath != "" {
					if current, err := readDirGenerationID(pair.manifestPath); err == nil {
						generation = current
						if current == syncedGenerations[baseDir] {
							filesContentHashPath[baseDir] = newHash
							continue
						}
						reloadNeeded = true
					}
				}
				if !reloadNeeded {
					continue
				}
				synced := true
				if pair != nil {
					if err := pair.sync(); err != nil {
						logger.Errorf("cannot copy dir %s to target: %s", pair.src, err)
						synced = false
					}
				}
				if !synced {
					continue
				}
				filesContentHashPath[baseDir] = newHash
				if generation != "" {
					syncedGenerations[baseDir] = generation
				}
				triggerReload()
			}
		}
	}()
}

func (dw *dirWatcher) close() {
	dw.wg.Wait()
}

var firstGzipBytes = []byte{0x1f, 0x8b, 0x08}

// maybeDecompress returns data decompressed if gzip magic is detected, otherwise as-is.
func maybeDecompress(data []byte) ([]byte, error) {
	if len(data) <= 3 || !bytes.Equal(data[:3], firstGzipBytes) {
		return data, nil
	}
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("cannot create gzip reader: %w", err)
	}
	defer r.Close()
	return io.ReadAll(r)
}

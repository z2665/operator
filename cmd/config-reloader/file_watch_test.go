package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

func TestDirWatcherProcessesRegularFilesWithDoubleDotsInName(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "rules..yaml")
	if err := os.WriteFile(file, []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write initial file: %v", err)
	}

	dw, err := newDirWatchers([]string{dir}, nil)
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	// Drain the update queued by the initial sync.
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync")
	}

	if err := os.WriteFile(file, []byte("groups:\n- name: test\n"), 0o644); err != nil {
		t.Fatalf("failed to update file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after modifying a regular file containing '..' in its name")
	}
}

func TestDirWatcherSkipsKubernetesHiddenEntries(t *testing.T) {
	dir := t.TempDir()
	visibleFile := filepath.Join(dir, "rules.yaml")
	if err := os.WriteFile(visibleFile, []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write visible file: %v", err)
	}
	hiddenFile := filepath.Join(dir, "..data")
	if err := os.WriteFile(hiddenFile, []byte("v1\n"), 0o644); err != nil {
		t.Fatalf("failed to write hidden file: %v", err)
	}

	dw, err := newDirWatchers([]string{dir}, nil)
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	// Drain the update queued by the initial sync.
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync")
	}

	if err := os.WriteFile(hiddenFile, []byte("v2\n"), 0o644); err != nil {
		t.Fatalf("failed to update hidden file: %v", err)
	}

	select {
	case <-updates:
		t.Fatal("did not expect update after modifying kubernetes hidden entry")
	case <-time.After(300 * time.Millisecond):
	}

	if err := os.WriteFile(visibleFile, []byte("groups:\n- name: test\n"), 0o644); err != nil {
		t.Fatalf("failed to update visible file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after modifying visible file")
	}
}

func TestDirWatcherTriggersUpdateWhenFileRemoved(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "rules.yaml")
	if err := os.WriteFile(file, []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write initial file: %v", err)
	}

	dw, err := newDirWatchers([]string{dir}, nil)
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	// Drain the update queued by the initial sync.
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync")
	}

	if err := os.Remove(file); err != nil {
		t.Fatalf("failed to remove watched file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after removing watched file")
	}
}

func TestDirWatcherTriggersReloadAfterInitialSync(t *testing.T) {
	srcDir := t.TempDir()
	targetDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(targetDir, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write stale target file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "rules.yaml"), []byte("groups:\n- name: test\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}

	dw, err := newDirWatchers([]string{srcDir}, []string{targetDir})
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync replaced stale target content")
	}

	data, err := os.ReadFile(filepath.Join(targetDir, "rules.yaml"))
	if err != nil {
		t.Fatalf("failed to read target file after initial sync: %v", err)
	}
	if string(data) != "groups:\n- name: test\n" {
		t.Fatalf("unexpected target content after initial sync: %q", data)
	}
}

func TestDirWatcherRetriesFailedInitialSyncOnNextEvent(t *testing.T) {
	srcDir := t.TempDir()
	base := t.TempDir()
	blocker := filepath.Join(base, "blocked")
	targetDir := filepath.Join(blocker, "out")
	if err := os.WriteFile(filepath.Join(srcDir, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}
	// A regular file at the target's parent path makes the initial sync fail.
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatalf("failed to write blocker file: %v", err)
	}

	dw, err := newDirWatchers([]string{srcDir}, []string{targetDir})
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	// No startup reload: nothing was synced.
	select {
	case <-updates:
		t.Fatal("did not expect update while the initial sync fails")
	case <-time.After(300 * time.Millisecond):
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatalf("failed to remove blocker file: %v", err)
	}
	// Rewriting the same content still triggers the sync: the hash of the
	// failed pair was never committed to the cache.
	if err := os.WriteFile(filepath.Join(srcDir, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to rewrite source file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync retry succeeded")
	}

	data, err := os.ReadFile(filepath.Join(targetDir, "rules.yaml"))
	if err != nil {
		t.Fatalf("failed to read target file after retried sync: %v", err)
	}
	if string(data) != "groups: []\n" {
		t.Fatalf("unexpected target content after retried sync: %q", data)
	}
}

func TestDirWatcherReloadsSyncedPairsWhenAnotherFails(t *testing.T) {
	srcA := t.TempDir()
	targetA := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcA, "rules.yaml"), []byte("groups:\n- name: a\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}
	srcB := t.TempDir()
	base := t.TempDir()
	blocker := filepath.Join(base, "blocked")
	targetB := filepath.Join(blocker, "out")
	if err := os.WriteFile(filepath.Join(srcB, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}
	// A regular file at targetB's parent path makes its sync fail permanently.
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatalf("failed to write blocker file: %v", err)
	}

	dw, err := newDirWatchers([]string{srcA, srcB}, []string{targetA, targetB})
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update for the synced pair despite the failing pair")
	}

	data, err := os.ReadFile(filepath.Join(targetA, "rules.yaml"))
	if err != nil {
		t.Fatalf("failed to read synced target file: %v", err)
	}
	if string(data) != "groups:\n- name: a\n" {
		t.Fatalf("unexpected synced target content: %q", data)
	}
}

func TestDirWatcherProcessesEventsWhileAnotherPairFails(t *testing.T) {
	srcA := t.TempDir()
	targetA := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcA, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}
	srcB := t.TempDir()
	base := t.TempDir()
	blocker := filepath.Join(base, "blocked")
	targetB := filepath.Join(blocker, "out")
	if err := os.WriteFile(filepath.Join(srcB, "rules.yaml"), []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write source file: %v", err)
	}
	// A regular file at targetB's parent path makes its sync fail.
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatalf("failed to write blocker file: %v", err)
	}

	dw, err := newDirWatchers([]string{srcA, srcB}, []string{targetA, targetB})
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	// Drain the initial reload.
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync")
	}

	// Keep staging file outside watched dir, so watcher observes only final rename.
	updatedFile, err := os.CreateTemp(filepath.Dir(srcA), "rules.yaml.new-")
	if err != nil {
		t.Fatalf("failed to create staging file: %v", err)
	}
	defer func() { _ = os.Remove(updatedFile.Name()) }()
	if _, err := updatedFile.Write([]byte("groups:\n- name: test\n")); err != nil {
		_ = updatedFile.Close()
		t.Fatalf("failed to write staging file: %v", err)
	}
	if err := updatedFile.Close(); err != nil {
		t.Fatalf("failed to close staging file: %v", err)
	}
	if err := os.Rename(updatedFile.Name(), filepath.Join(srcA, "rules.yaml")); err != nil {
		t.Fatalf("failed to update source file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update from event loop while another pair's sync fails")
	}

	data, err := os.ReadFile(filepath.Join(targetA, "rules.yaml"))
	if err != nil {
		t.Fatalf("failed to read target file: %v", err)
	}
	if string(data) != "groups:\n- name: test\n" {
		t.Fatalf("unexpected target content: %q", data)
	}
}

func TestDirWatcherNoInitialReloadWithoutWatchedDirs(t *testing.T) {
	dw, err := newDirWatchers(nil, nil)
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	select {
	case <-updates:
		t.Fatal("did not expect update on start without watched dirs")
	case <-time.After(300 * time.Millisecond):
	}
}

func TestDirWatcherSyncRemovesDeletedFilesFromTargetDir(t *testing.T) {
	srcDir := t.TempDir()
	targetDir := t.TempDir()
	file := filepath.Join(srcDir, "rules.yaml")
	targetFile := filepath.Join(targetDir, "rules.yaml")
	if err := os.WriteFile(file, []byte("groups: []\n"), 0o644); err != nil {
		t.Fatalf("failed to write initial source file: %v", err)
	}

	dw, err := newDirWatchers([]string{srcDir}, []string{targetDir})
	if err != nil {
		t.Fatalf("failed to create dir watcher: %v", err)
	}

	updates := make(chan struct{}, 10)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	if _, err := os.Stat(targetFile); err != nil {
		t.Fatalf("expected file to exist in target dir after initial sync: %v", err)
	}

	// Drain the update queued by the initial sync.
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after initial sync")
	}

	if err := os.Remove(file); err != nil {
		t.Fatalf("failed to remove source file: %v", err)
	}

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected update after removing source file")
	}

	if _, err := os.Stat(targetFile); !os.IsNotExist(err) {
		t.Fatalf("expected target file to be removed after source deletion, got err=%v", err)
	}
}

func TestDirWatcherProjectedVolumeChangesAreDeduplicated(t *testing.T) {
	src := t.TempDir()
	target := filepath.Join(t.TempDir(), "synced")
	firstCompressed := gzipForGenerationTest(t, []byte("groups:\n- name: first\n"))
	firstGeneration := writeProjectedGeneration(t, src, 1, "generation-1", firstCompressed)
	setProjectedDataLink(t, src, firstGeneration)
	for _, name := range []string{"rules.yaml", "rules-manifest.json"} {
		if err := os.Symlink(filepath.Join("..data", name), filepath.Join(src, name)); err != nil {
			t.Fatal(err)
		}
	}

	manifestPath := filepath.Join(src, "rules-manifest.json")
	dw, err := newDirWatchersWithManifest([]string{src}, []string{target}, manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	updates := make(chan struct{}, 20)
	ctx, cancel := context.WithCancel(context.Background())
	dw.start(ctx, updates)
	defer dw.close()
	defer cancel()

	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected initial sync update")
	}

	sameGeneration := writeProjectedGeneration(t, src, 2, "generation-1", firstCompressed)
	setProjectedDataLink(t, src, sameGeneration)
	if err := os.RemoveAll(firstGeneration); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		filepath.Join(src, "..data"),
		filepath.Join(src, "rules.yaml"),
		filepath.Join(firstGeneration, "rules.yaml"),
	} {
		dw.w.Events <- fsnotify.Event{Name: name, Op: fsnotify.Write}
	}
	select {
	case <-updates:
		t.Fatal("same logical generation must not trigger another reload")
	case <-time.After(400 * time.Millisecond):
	}

	manifestData, err := os.ReadFile(filepath.Join(sameGeneration, "rules-manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	manifestData = append(manifestData, '\n')
	if err := os.WriteFile(filepath.Join(sameGeneration, "rules-manifest.json"), manifestData, 0o644); err != nil {
		t.Fatal(err)
	}
	dw.w.Events <- fsnotify.Event{Name: manifestPath, Op: fsnotify.Write}
	select {
	case <-updates:
		t.Fatal("a different representation of the same generation must not trigger a reload")
	case <-time.After(400 * time.Millisecond):
	}

	secondCompressed := gzipForGenerationTest(t, []byte("groups:\n- name: second\n"))
	secondGeneration := writeProjectedGeneration(t, src, 3, "generation-2", secondCompressed)
	setProjectedDataLink(t, src, secondGeneration)
	if err := os.RemoveAll(sameGeneration); err != nil {
		t.Fatal(err)
	}
	dw.w.Events <- fsnotify.Event{Name: filepath.Join(src, "..data"), Op: fsnotify.Write}
	select {
	case <-updates:
	case <-time.After(2 * time.Second):
		t.Fatal("expected one reload for a new logical generation")
	}
	assertGenerationRuleContent(t, filepath.Join(target, "rules.yaml"), "groups:\n- name: second\n")

	for _, name := range []string{filepath.Join(src, "..data"), filepath.Join(src, "rules.yaml")} {
		dw.w.Events <- fsnotify.Event{Name: name, Op: fsnotify.Write}
	}
	select {
	case <-updates:
		t.Fatal("duplicate events for a synced generation must not trigger another reload")
	case <-time.After(400 * time.Millisecond):
	}
}

func writeProjectedGeneration(t *testing.T, src string, revision int, generation string, compressed []byte) string {
	t.Helper()
	dir := filepath.Join(src, fmt.Sprintf("..2026_%02d", revision))
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.yaml"), compressed, 0o644); err != nil {
		t.Fatal(err)
	}
	writeGenerationManifest(t, filepath.Join(dir, "rules-manifest.json"), generation, map[string][]byte{"rules.yaml": compressed})
	return dir
}

func setProjectedDataLink(t *testing.T, src, generationDir string) {
	t.Helper()
	next := filepath.Join(src, "..data.next")
	if err := os.Symlink(filepath.Base(generationDir), next); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, filepath.Join(src, "..data")); err != nil {
		t.Fatal(err)
	}
}

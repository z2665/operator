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
	"sort"
	"testing"
	"time"
)

func TestDirPairSyncValidatesGeneration(t *testing.T) {
	src := t.TempDir()
	target := filepath.Join(t.TempDir(), "synced")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(src, "rules-manifest.json")
	rulePath := filepath.Join(src, "default.example.yaml")
	firstCompressed := gzipForGenerationTest(t, []byte("groups:\n- name: first\n"))
	if err := os.WriteFile(rulePath, firstCompressed, 0o644); err != nil {
		t.Fatal(err)
	}
	writeGenerationManifest(t, manifestPath, "generation-1", map[string][]byte{"default.example.yaml": firstCompressed})

	pair := dirPair{src: src, target: target, manifestPath: manifestPath}
	if err := pair.sync(); err != nil {
		t.Fatalf("valid generation must sync: %v", err)
	}
	assertGenerationRuleContent(t, filepath.Join(target, "default.example.yaml"), "groups:\n- name: first\n")
	if _, err := os.Stat(filepath.Join(target, "rules-manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("manifest must not be copied to the rule directory: %v", err)
	}

	secondCompressed := gzipForGenerationTest(t, []byte("groups:\n- name: second\n"))
	if err := os.WriteFile(rulePath, secondCompressed, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := pair.sync(); !errors.Is(err, errDirGenerationMismatch) {
		t.Fatalf("stale manifest must reject mixed generation, got %v", err)
	}
	assertGenerationRuleContent(t, filepath.Join(target, "default.example.yaml"), "groups:\n- name: first\n")

	if err := os.WriteFile(filepath.Join(src, "extra.yaml"), []byte("extra"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeGenerationManifest(t, manifestPath, "generation-2", map[string][]byte{"default.example.yaml": secondCompressed})
	if err := pair.sync(); !errors.Is(err, errDirGenerationMismatch) {
		t.Fatalf("unexpected projected file must reject generation, got %v", err)
	}
	if err := os.Remove(filepath.Join(src, "extra.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := pair.sync(); err != nil {
		t.Fatalf("updated generation must sync: %v", err)
	}
	assertGenerationRuleContent(t, filepath.Join(target, "default.example.yaml"), "groups:\n- name: second\n")
}

func TestSyncDirPairOnInitWaitsForCompleteGeneration(t *testing.T) {
	src := t.TempDir()
	target := filepath.Join(t.TempDir(), "synced")
	manifestPath := filepath.Join(src, "rules-manifest.json")
	compressed := gzipForGenerationTest(t, []byte("groups:\n- name: ready\n"))
	if err := os.WriteFile(filepath.Join(src, "default.example.yaml"), compressed, 0o644); err != nil {
		t.Fatal(err)
	}
	writeGenerationManifest(t, manifestPath, "stale", map[string][]byte{"default.example.yaml": []byte("stale")})

	oldInterval, oldTimeout := generationWaitInterval, generationWaitTimeout
	generationWaitInterval = 5 * time.Millisecond
	generationWaitTimeout = 300 * time.Millisecond
	defer func() {
		generationWaitInterval = oldInterval
		generationWaitTimeout = oldTimeout
	}()
	readyManifest := generationManifestJSON("ready", map[string][]byte{"default.example.yaml": compressed})
	time.AfterFunc(20*time.Millisecond, func() {
		_ = os.WriteFile(manifestPath, readyManifest, 0o644)
	})

	pair := dirPair{src: src, target: target, manifestPath: manifestPath}
	if err := syncDirPairOnInit(context.Background(), &pair); err != nil {
		t.Fatalf("init must wait for the matching generation: %v", err)
	}
	assertGenerationRuleContent(t, filepath.Join(target, "default.example.yaml"), "groups:\n- name: ready\n")
}

func generationManifestJSON(generation string, files map[string][]byte) []byte {
	type manifestFile struct {
		Name   string `json:"name"`
		SHA256 string `json:"sha256"`
	}
	manifest := struct {
		Generation  string         `json:"generation"`
		BucketCount int            `json:"bucketCount"`
		Files       []manifestFile `json:"files"`
	}{Generation: generation, BucketCount: 1}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		manifest.Files = append(manifest.Files, manifestFile{
			Name:   name,
			SHA256: fmt.Sprintf("%x", sha256.Sum256(files[name])),
		})
	}
	data, _ := json.Marshal(manifest)
	return data
}

func writeGenerationManifest(t *testing.T, path, generation string, files map[string][]byte) {
	t.Helper()
	if err := os.WriteFile(path, generationManifestJSON(generation, files), 0o644); err != nil {
		t.Fatal(err)
	}
}

func gzipForGenerationTest(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertGenerationRuleContent(t *testing.T, path, expected string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(data[:min(len(data), 3)], []byte{0x1f, 0x8b, 0x08}) {
		r, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		data, err = io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
	}
	if string(data) != expected {
		t.Fatalf("unexpected rule content: got %q, want %q", data, expected)
	}
}

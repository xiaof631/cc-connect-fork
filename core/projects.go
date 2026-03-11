package core

import (
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ResolveProjectTargets merges explicitly configured targets with projects
// discovered under baseDir. Explicit targets take priority, discovered
// projects are appended if they are not duplicates.
func ResolveProjectTargets(configTargets []ProjectTarget, baseDir string) []ProjectTarget {
	var result []ProjectTarget
	seen := make(map[string]bool)

	for _, t := range configTargets {
		result = append(result, t)
		abs, _ := filepath.Abs(t.WorkDir)
		seen[abs] = true
	}

	if baseDir != "" {
		for _, t := range scanBaseDir(baseDir) {
			abs, _ := filepath.Abs(t.WorkDir)
			if !seen[abs] {
				result = append(result, t)
				seen[abs] = true
			}
		}
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Name < result[j].Name
	})

	return result
}

// scanBaseDir scans a base directory for project subdirectories (up to 2 levels).
func scanBaseDir(baseDir string) []ProjectTarget {
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		slog.Error("project scan failed", "dir", baseDir, "error", err)
		return nil
	}

	var targets []ProjectTarget

	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}

		subDir := filepath.Join(baseDir, entry.Name())

		// If directory has common project markers, treat it as a project root.
		if isProjectDir(subDir) {
			targets = append(targets, ProjectTarget{
				Name:    entry.Name(),
				WorkDir: subDir,
			})
			continue
		}

		// Otherwise treat as a category directory and scan one level deeper.
		subEntries, err := os.ReadDir(subDir)
		if err != nil {
			continue
		}

		hasSubProjects := false
		for _, sub := range subEntries {
			if sub.IsDir() && !strings.HasPrefix(sub.Name(), ".") {
				hasSubProjects = true
				targets = append(targets, ProjectTarget{
					Name:    entry.Name() + "/" + sub.Name(),
					WorkDir: filepath.Join(subDir, sub.Name()),
				})
			}
		}

		if !hasSubProjects {
			targets = append(targets, ProjectTarget{
				Name:    entry.Name(),
				WorkDir: subDir,
			})
		}
	}

	return targets
}

func isProjectDir(dir string) bool {
	dirMarkers := []string{".git", ".claude", ".codex", ".cursor", ".gemini", ".iflow"}
	for _, marker := range dirMarkers {
		if info, err := os.Stat(filepath.Join(dir, marker)); err == nil && info.IsDir() {
			return true
		}
	}

	fileMarkers := []string{"AGENTS.md", "CLAUDE.md", "GEMINI.md"}
	for _, marker := range fileMarkers {
		if info, err := os.Stat(filepath.Join(dir, marker)); err == nil && !info.IsDir() {
			return true
		}
	}

	return false
}

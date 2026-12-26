package cli

import (
	"fmt"
	"io"
	"io/fs"
	"sync"
)

// Keep diagnostics off the progress display and bound memory even when a
// whole subtree is disappearing. The walker and writer can both skip files.
type archiveReport struct {
	skipped archiveIssues
	changed archiveIssues
	partial archiveIssues
	renamed archiveIssues
}

type archiveIssues struct {
	mu       sync.Mutex
	count    int
	examples []string
}

func (issues *archiveIssues) add(name string, err error) {
	issues.mu.Lock()
	defer issues.mu.Unlock()
	issues.count++
	if len(issues.examples) < 10 {
		if pe, ok := err.(*fs.PathError); ok {
			err = fmt.Errorf("%s: %w", pe.Op, pe.Err)
		}
		issues.examples = append(issues.examples, fmt.Sprintf("%q: %q", name, err.Error()))
	}
}

// Read only after the archive producer has finished.
func (r *archiveReport) emptyError() error {
	if len(r.skipped.examples) == 0 {
		return errMissingInput
	}
	return fmt.Errorf("no archivable entries (%d skipped): %s", r.skipped.count, r.skipped.examples[0])
}

func (r *archiveReport) print(dst io.Writer) {
	if r.skipped.count+r.changed.count+r.partial.count+r.renamed.count == 0 {
		return
	}
	for _, group := range []struct {
		label  string
		issues *archiveIssues
	}{
		{"partial", &r.partial}, {"skipped", &r.skipped},
		{"changed", &r.changed}, {"renamed", &r.renamed},
	} {
		for _, example := range group.issues.examples {
			fmt.Fprintf(dst, "warning: archive %s %s\n", group.label, example)
		}
		if more := group.issues.count - len(group.issues.examples); more > 0 {
			fmt.Fprintf(dst, "warning: archive %s: %d more not shown\n", group.label, more)
		}
	}
	fmt.Fprintf(dst, "warning: archive summary: skipped=%d changed=%d partial=%d renamed=%d\n",
		r.skipped.count, r.changed.count, r.partial.count, r.renamed.count)
}

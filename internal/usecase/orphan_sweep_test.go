//nolint:testpackage // depguard usecase: fake-порты объявляются в том же пакете.
package usecase

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type sweepFiles struct {
	files     []StoredFile
	chunk     int
	batches   int
	listErr   error
	deleteErr map[string]error
	deleted   []string
}

func (f *sweepFiles) List(_ context.Context, _ int, yield func([]StoredFile) error) error {
	if f.listErr != nil {
		return f.listErr
	}
	size := f.chunk
	if size <= 0 {
		size = max(len(f.files), 1)
	}
	for batch := range slices.Chunk(f.files, size) {
		f.batches++
		if err := yield(batch); err != nil {
			return err
		}
	}
	return nil
}

func (f *sweepFiles) Delete(_ context.Context, key string) error {
	if err := f.deleteErr[key]; err != nil {
		return err
	}
	f.deleted = append(f.deleted, key)
	return nil
}

type sweepRefs struct {
	referenced map[string]bool
	// appearOnRecheck — ключи, на которые ссылка появляется между пакетной проверкой и удалением.
	appearOnRecheck map[string]bool
	err             error
}

func (r *sweepRefs) ReferencedKeys(_ context.Context, keys []string) ([]string, error) {
	if r.err != nil {
		return nil, r.err
	}
	var out []string
	for _, k := range keys {
		if r.referenced[k] || (len(keys) == 1 && r.appearOnRecheck[k]) {
			out = append(out, k)
		}
	}
	return out, nil
}

func newSweep(files *sweepFiles, refs *sweepRefs, now time.Time) *OrphanSweep {
	return NewOrphanSweep(files, refs, speechTestClock{now: now}, time.Hour, nil)
}

func TestOrphanSweepRemovesOldUnreferencedFile(t *testing.T) {
	now := time.Unix(100000, 0)
	files := &sweepFiles{files: []StoredFile{{Key: "orphan", ModTime: now.Add(-2 * time.Hour)}}}

	n, err := newSweep(files, &sweepRefs{}, now).Sweep(t.Context())

	if err != nil || n != 1 || !slices.Equal(files.deleted, []string{"orphan"}) {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepProcessesEveryBatch(t *testing.T) {
	now := time.Unix(100000, 0)
	old := now.Add(-2 * time.Hour)
	files := &sweepFiles{chunk: 1, files: []StoredFile{
		{Key: "a", ModTime: old}, {Key: "b", ModTime: old}, {Key: "c", ModTime: old},
	}}
	refs := &sweepRefs{referenced: map[string]bool{"b": true}}

	n, err := newSweep(files, refs, now).Sweep(t.Context())

	if err != nil || n != 2 || files.batches != 3 || !slices.Equal(files.deleted, []string{"a", "c"}) {
		t.Fatalf("Sweep() = %d, %v; batches %d, deleted %v", n, err, files.batches, files.deleted)
	}
}

func TestOrphanSweepKeepsFreshReferencedAndCleanupFiles(t *testing.T) {
	now := time.Unix(100000, 0)
	old := now.Add(-2 * time.Hour)
	files := &sweepFiles{files: []StoredFile{
		{Key: "fresh", ModTime: now.Add(-time.Minute)},
		{Key: "boundary", ModTime: now.Add(-time.Hour + time.Second)},
		{Key: "meeting", ModTime: old},
		{Key: "cleanup", ModTime: old},
	}}
	refs := &sweepRefs{referenced: map[string]bool{"meeting": true, "cleanup": true}}

	n, err := newSweep(files, refs, now).Sweep(t.Context())

	if err != nil || n != 0 || len(files.deleted) != 0 {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepRemovesFileExactlyAtMinAge(t *testing.T) {
	now := time.Unix(100000, 0)
	files := &sweepFiles{files: []StoredFile{{Key: "edge", ModTime: now.Add(-time.Hour)}}}

	n, err := newSweep(files, &sweepRefs{}, now).Sweep(t.Context())

	if err != nil || n != 1 || !slices.Equal(files.deleted, []string{"edge"}) {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepRechecksReferencesBeforeDelete(t *testing.T) {
	now := time.Unix(100000, 0)
	files := &sweepFiles{files: []StoredFile{{Key: "late", ModTime: now.Add(-2 * time.Hour)}}}
	refs := &sweepRefs{appearOnRecheck: map[string]bool{"late": true}}

	n, err := newSweep(files, refs, now).Sweep(t.Context())

	if err != nil || n != 0 || len(files.deleted) != 0 {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepContinuesAfterDeleteError(t *testing.T) {
	now := time.Unix(100000, 0)
	old := now.Add(-2 * time.Hour)
	boom := errors.New("disk")
	files := &sweepFiles{
		files:     []StoredFile{{Key: "a", ModTime: old}, {Key: "b", ModTime: old}},
		deleteErr: map[string]error{"a": boom},
	}

	n, err := newSweep(files, &sweepRefs{}, now).Sweep(t.Context())

	if !errors.Is(err, boom) || n != 1 || !slices.Equal(files.deleted, []string{"b"}) {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepReportsListAndReferenceErrors(t *testing.T) {
	now := time.Unix(100000, 0)
	boom := errors.New("down")

	files := &sweepFiles{listErr: boom}
	if _, err := newSweep(files, &sweepRefs{}, now).Sweep(t.Context()); !errors.Is(err, boom) {
		t.Fatalf("list error = %v", err)
	}

	files = &sweepFiles{files: []StoredFile{{Key: "a", ModTime: now.Add(-2 * time.Hour)}}}
	n, err := newSweep(files, &sweepRefs{err: boom}, now).Sweep(t.Context())
	if !errors.Is(err, boom) || n != 0 || len(files.deleted) != 0 {
		t.Fatalf("reference error: %d, %v, deleted %v", n, err, files.deleted)
	}
}

func TestOrphanSweepStopsOnCancelledContext(t *testing.T) {
	now := time.Unix(100000, 0)
	files := &sweepFiles{files: []StoredFile{{Key: "a", ModTime: now.Add(-2 * time.Hour)}}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	n, err := newSweep(files, &sweepRefs{}, now).Sweep(ctx)

	if !errors.Is(err, context.Canceled) || n != 0 || len(files.deleted) != 0 {
		t.Fatalf("Sweep() = %d, %v; deleted %v", n, err, files.deleted)
	}
}

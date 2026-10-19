package job

import (
	"os"
	"os/exec"
	"runtime/debug"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWindowsJobRecordReadsReleaseTheirHandles(t *testing.T) {
	const child = "OA_JOB_RECORD_HANDLE_TEST_CHILD"
	if os.Getenv(child) != "1" {
		run := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWindowsJobRecordReadsReleaseTheirHandles$")
		run.Env = append(os.Environ(), child+"=1")
		if out, err := run.CombinedOutput(); err != nil {
			t.Fatalf("read handles in the isolated test process: %v\n%s", err, out)
		}
		return
	}

	// An unreachable *os.File can be closed by a cleanup on a GC cycle.
	// Measure the explicit lifetime in this child with automatic GC off.
	previousGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previousGC)

	store, _ := newTestStore(t)
	id, err := store.Submit(sampleRecord())
	if err != nil {
		t.Fatal(err)
	}
	load := func() {
		t.Helper()
		if _, err := store.Load(id); err != nil {
			t.Fatal(err)
		}
	}
	// Warm both access modes before sampling. The defect leaked one handle
	// every second load, which exceeds a small allowance for native noise.
	load()
	load()
	getCount := windows.NewLazySystemDLL("kernel32.dll").NewProc("GetProcessHandleCount")
	count := func() uint32 {
		t.Helper()
		var handles uint32
		if ok, _, err := getCount.Call(uintptr(windows.CurrentProcess()), uintptr(unsafe.Pointer(&handles))); ok == 0 {
			t.Fatalf("GetProcessHandleCount: %v", err)
		}
		return handles
	}
	before := count()
	const reads, backgroundHandles = 32, 2
	for range reads {
		load()
	}
	if after := count(); after > before+backgroundHandles {
		t.Fatalf("%d job record loads grew the Windows handle count from %d to %d", reads, before, after)
	}
}

package mr

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func testDirectory(t *testing.T) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(old) })
}

func staged(t *testing.T, task TaskReply, contents string) []string {
	t.Helper()
	count := task.NReduce
	if task.Kind == TaskReduce {
		count = 1
	}
	var names []string
	for i := 0; i < count; i++ {
		f, err := os.CreateTemp(".", attemptPrefix(task.Kind, task.ID, task.Attempt, i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(contents); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		name := filepath.Base(f.Name()) + ".ready"
		if err := os.Rename(f.Name(), name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	return names
}

func request(t *testing.T, c *Coordinator) TaskReply {
	t.Helper()
	var task TaskReply
	if err := c.RequestTask(&TaskRequest{}, &task); err != nil {
		t.Fatal(err)
	}
	return task
}

func report(t *testing.T, c *Coordinator, task TaskReply, files []string) bool {
	t.Helper()
	var reply ReportReply
	if err := c.ReportTask(&ReportArgs{Kind: task.Kind, ID: task.ID, Attempt: task.Attempt, Success: true, Files: files}, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Accepted
}

func TestStaleMapCannotReplaceManifest(t *testing.T) {
	testDirectory(t)
	c := &Coordinator{inputs: []string{"input"}, maps: make([]task, 1), reduces: make([]task, 1)}
	old := request(t, c)
	c.maps[0].start = time.Now().Add(-taskTimeout - time.Second)
	current := request(t, c)
	good := staged(t, current, "current")
	if !report(t, c, current, good) {
		t.Fatal("current attempt rejected")
	}
	late := staged(t, old, "stale")
	if report(t, c, old, late) {
		t.Fatal("stale attempt accepted")
	}
	reduce := request(t, c)
	if reduce.Kind != TaskReduce || len(reduce.Files) != 1 || reduce.Files[0] != good[0] {
		t.Fatalf("wrong manifest: %+v", reduce)
	}
}

func TestStaleReduceCannotOverwriteOutput(t *testing.T) {
	testDirectory(t)
	c := &Coordinator{reduces: make([]task, 1)}
	old := request(t, c)
	c.reduces[0].start = time.Now().Add(-taskTimeout - time.Second)
	current := request(t, c)
	good := staged(t, current, "key 2\n")
	if !report(t, c, current, good) {
		t.Fatal("current attempt rejected")
	}
	// A repeated successful report must not try to rename its already moved file.
	if !report(t, c, current, good) {
		t.Fatal("duplicate report not idempotent")
	}
	if report(t, c, old, staged(t, old, "key 999\n")) {
		t.Fatal("stale attempt accepted")
	}
	data, err := os.ReadFile("mr-out-0")
	if err != nil || string(data) != "key 2\n" {
		t.Fatalf("committed output changed: %q %v", data, err)
	}
	if !c.Done() || request(t, c).Kind != TaskExit {
		t.Fatal("job did not finish")
	}
}

func TestMapBarrierAndFailureReassignment(t *testing.T) {
	testDirectory(t)
	c := &Coordinator{inputs: []string{"a", "b"}, maps: make([]task, 2), reduces: make([]task, 1)}
	a, b := request(t, c), request(t, c)
	if !report(t, c, a, staged(t, a, "")) {
		t.Fatal("map rejected")
	}
	if request(t, c).Kind != TaskWait || c.Done() {
		t.Fatal("crossed Map barrier")
	}
	var reply ReportReply
	c.ReportTask(&ReportArgs{Kind: b.Kind, ID: b.ID, Attempt: b.Attempt, Success: false}, &reply)
	retry := request(t, c)
	if retry.Kind != TaskMap || retry.ID != b.ID || retry.Attempt <= b.Attempt {
		t.Fatalf("failure not reassigned: %+v", retry)
	}
	if !report(t, c, retry, staged(t, retry, "")) || request(t, c).Kind != TaskReduce {
		t.Fatal("barrier did not open")
	}
}

func TestConcurrentRequestsHaveUniqueAssignments(t *testing.T) {
	c := &Coordinator{inputs: make([]string, 20), maps: make([]task, 20), reduces: make([]task, 2)}
	var wg sync.WaitGroup
	results := make(chan TaskReply, 40)
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); var r TaskReply; c.RequestTask(&TaskRequest{}, &r); results <- r }()
	}
	wg.Wait()
	close(results)
	seen := map[int]bool{}
	for r := range results {
		if r.Kind == TaskMap {
			if seen[r.ID] {
				t.Fatalf("duplicate assignment %d", r.ID)
			}
			seen[r.ID] = true
		}
	}
	if len(seen) != 20 {
		t.Fatalf("assigned %d tasks", len(seen))
	}
}

func TestCorruptJSONIsAnError(t *testing.T) {
	testDirectory(t)
	if err := os.WriteFile("bad.json", []byte("{\"Key\":\"x\",\"Value\":\"1\"}\n{broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readPartition("bad.json"); err == nil {
		t.Fatal("corrupt JSON silently accepted")
	}
}

func TestEmptyInputProducesEmptyPartitions(t *testing.T) {
	testDirectory(t)
	if err := os.WriteFile("empty", nil, 0600); err != nil {
		t.Fatal(err)
	}
	task := TaskReply{Kind: TaskMap, ID: 0, Attempt: 1, NReduce: 3, Files: []string{"empty"}}
	files, err := runMap(task, func(string, string) []KeyValue { return nil })
	if err != nil || len(files) != 3 {
		t.Fatalf("partitions: %v %v", files, err)
	}
	for _, f := range files {
		kvs, err := readPartition(f)
		if err != nil || len(kvs) != 0 {
			t.Fatalf("empty partition: %v %v", kvs, err)
		}
	}
	_, err = runReduce(TaskReply{Kind: TaskReduce, ID: 0, Attempt: 1, Files: files}, func(string, []string) string { panic("must not be called") })
	if err != nil {
		t.Fatal(fmt.Errorf("empty reduce: %w", err))
	}
}

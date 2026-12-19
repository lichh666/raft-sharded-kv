package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const taskTimeout = 10 * time.Second

type taskState int

const (
	idle taskState = iota
	running
	completed
)

type task struct {
	state   taskState
	start   time.Time
	attempt int
	files   []string // Immutable files of the accepted Map attempt.
}
type Coordinator struct {
	mu      sync.Mutex
	inputs  []string
	maps    []task
	reduces []task
}

func allDone(tasks []task) bool {
	for i := range tasks {
		if tasks[i].state != completed {
			return false
		}
	}
	return true
}

// Called with mu held. Reassignment invalidates the old lease.
func assign(tasks []task) int {
	now := time.Now()
	for i := range tasks {
		t := &tasks[i]
		if t.state == idle || (t.state == running && now.Sub(t.start) >= taskTimeout) {
			if t.state == running {
				log.Printf("retry task=%d old_attempt=%d after=%s", i, t.attempt, now.Sub(t.start).Round(time.Millisecond))
			}
			t.state, t.start = running, now
			t.attempt++
			return i
		}
	}
	return -1
}
func (c *Coordinator) RequestTask(_ *TaskRequest, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	*reply = TaskReply{Kind: TaskWait, NReduce: len(c.reduces)}
	if !allDone(c.maps) {
		if id := assign(c.maps); id >= 0 {
			reply.Kind, reply.ID, reply.Attempt = TaskMap, id, c.maps[id].attempt
			reply.Files = []string{c.inputs[id]}
		}
		return nil
	}
	if !allDone(c.reduces) {
		if id := assign(c.reduces); id >= 0 {
			reply.Kind, reply.ID, reply.Attempt = TaskReduce, id, c.reduces[id].attempt
			for i := range c.maps {
				reply.Files = append(reply.Files, c.maps[i].files[id])
			}
		}
		return nil
	}
	reply.Kind = TaskExit
	return nil
}
func (c *Coordinator) ReportTask(args *ReportArgs, reply *ReportReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var tasks []task
	switch args.Kind {
	case TaskMap:
		tasks = c.maps
	case TaskReduce:
		tasks = c.reduces
	default:
		return nil
	}
	if args.ID < 0 || args.ID >= len(tasks) {
		return nil
	}
	t := &tasks[args.ID]
	if t.attempt != args.Attempt || t.state == idle {
		log.Printf("reject stale kind=%d task=%d attempt=%d", args.Kind, args.ID, args.Attempt)
		return nil
	}
	if t.state == completed {
		// The previous commit may have succeeded while its RPC reply was lost.
		reply.Accepted = args.Success
		return nil
	}
	if !args.Success {
		t.state = idle
		return nil
	}
	want := len(c.reduces)
	if args.Kind == TaskReduce {
		want = 1
	}
	if len(args.Files) != want {
		return fmt.Errorf("task %d: expected %d files", args.ID, want)
	}
	for partition, name := range args.Files {
		prefix := attemptPrefix(args.Kind, args.ID, args.Attempt, partition)
		if filepath.Base(name) != name || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".ready") {
			return fmt.Errorf("invalid attempt file %q", name)
		}
		info, err := os.Stat(name)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("not a regular file: %s", name)
		}
	}
	if args.Kind == TaskMap {
		// Reduce only reads the accepted manifest. Late workers cannot change it.
		t.files = append([]string(nil), args.Files...)
	} else {
		// Only the coordinator publishes final output, under the lease lock.
		if err := os.Rename(args.Files[0], fmt.Sprintf("mr-out-%d", args.ID)); err != nil {
			return err
		}
	}
	t.state = completed
	reply.Accepted = true
	return nil
}
func (c *Coordinator) server() {
	server := rpc.NewServer()
	if err := server.Register(c); err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(rpc.DefaultRPCPath, server)
	sock := coordinatorSock()
	if err := os.Remove(sock); err != nil && !os.IsNotExist(err) {
		log.Fatal(err)
	}
	listener, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatal("listen: ", err)
	}
	go http.Serve(listener, mux)
}
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return allDone(c.maps) && allDone(c.reduces)
}
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	if nReduce <= 0 {
		panic("nReduce must be positive")
	}
	c := &Coordinator{
		inputs: append([]string(nil), files...),
		maps:   make([]task, len(files)), reduces: make([]task, nReduce),
	}
	c.server()
	return c
}

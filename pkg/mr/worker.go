package mr

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type KeyValue struct {
	Key   string
	Value string
}

func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}
func Worker(mapf func(string, string) []KeyValue, reducef func(string, []string) string) {
	for {
		var t TaskReply
		if !call("Coordinator.RequestTask", &TaskRequest{}, &t) {
			if coordinatorGone() {
				return
			}
			continue
		}
		switch t.Kind {
		case TaskExit:
			return
		case TaskWait:
			time.Sleep(200 * time.Millisecond)
			continue
		case TaskMap, TaskReduce:
		default:
			time.Sleep(200 * time.Millisecond)
			continue
		}
		files, err := execute(t, mapf, reducef)
		if err != nil {
			log.Printf("kind=%d task=%d attempt=%d: %v", t.Kind, t.ID, t.Attempt, err)
		}
		args := ReportArgs{Kind: t.Kind, ID: t.ID, Attempt: t.Attempt, Success: err == nil, Files: files}
		for {
			var reply ReportReply
			if call("Coordinator.ReportTask", &args, &reply) {
				if !reply.Accepted {
					removeFiles(files)
				}
				break
			}
			if coordinatorGone() {
				// A lost reply may have committed Map files. Never delete them here.
				return
			}
		}
		if err != nil {
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// An application panic is reported as failure. os.Exit in crash.so still kills
// the process and is recovered by lease expiry at the coordinator.
func execute(t TaskReply, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) (files []string, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("application panic: %v", recovered)
		}
		if err != nil {
			removeFiles(files)
			files = nil
		}
	}()
	if t.Kind == TaskMap {
		return runMap(t, mapf)
	}
	return runReduce(t, reducef)
}

// Close first, then atomically rename to a unique attempt-specific ready file.
func writeAttempt(t TaskReply, partition int, write func(io.Writer) error) (string, error) {
	f, err := os.CreateTemp(".", attemptPrefix(t.Kind, t.ID, t.Attempt, partition))
	if err != nil {
		return "", err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	defer f.Close()
	if err := write(f); err != nil {
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	ready := filepath.Base(tmp) + ".ready"
	if err := os.Rename(tmp, ready); err != nil {
		return "", err
	}
	return ready, nil
}
func runMap(t TaskReply, mapf func(string, string) []KeyValue) (files []string, err error) {
	defer func() {
		if err != nil {
			removeFiles(files)
		}
	}()
	if t.NReduce <= 0 || len(t.Files) != 1 {
		return nil, fmt.Errorf("invalid Map assignment")
	}
	content, err := os.ReadFile(t.Files[0])
	if err != nil {
		return nil, err
	}
	buckets := make([][]KeyValue, t.NReduce)
	for _, kv := range mapf(t.Files[0], string(content)) {
		partition := ihash(kv.Key) % t.NReduce
		buckets[partition] = append(buckets[partition], kv)
	}
	for partition, bucket := range buckets {
		name, writeErr := writeAttempt(t, partition, func(w io.Writer) error {
			encoder := json.NewEncoder(w)
			for _, kv := range bucket {
				if err := encoder.Encode(&kv); err != nil {
					return err
				}
			}
			return nil
		})
		if writeErr != nil {
			return files, writeErr
		}
		files = append(files, name)
	}
	return files, nil
}
func readPartition(name string) ([]KeyValue, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var values []KeyValue
	decoder := json.NewDecoder(f)
	for {
		var kv KeyValue
		err := decoder.Decode(&kv)
		if err == io.EOF {
			return values, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", name, err)
		}
		values = append(values, kv)
	}
}
func runReduce(t TaskReply, reducef func(string, []string) string) ([]string, error) {
	var kva []KeyValue
	for _, name := range t.Files {
		part, err := readPartition(name)
		if err != nil {
			return nil, err
		}
		kva = append(kva, part...)
	}
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })
	name, err := writeAttempt(t, 0, func(w io.Writer) error {
		for i := 0; i < len(kva); {
			j := i + 1
			for j < len(kva) && kva[j].Key == kva[i].Key {
				j++
			}
			values := make([]string, j-i)
			for k := i; k < j; k++ {
				values[k-i] = kva[k].Value
			}
			if _, err := fmt.Fprintf(w, "%v %v\n", kva[i].Key, reducef(kva[i].Key, values)); err != nil {
				return err
			}
			i = j
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return []string{name}, nil
}
func removeFiles(files []string) {
	for _, name := range files {
		os.Remove(name)
	}
}

// net/rpc over HTTP CONNECT on the original Unix-domain socket. Deadlines
// bound the handshake and RPC so a transport fault cannot hang a worker.
func call(method string, args interface{}, reply interface{}) bool {
	conn, err := net.DialTimeout("unix", coordinatorSock(), 2*time.Second)
	if err != nil {
		return false
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "CONNECT "+rpc.DefaultRPCPath+" HTTP/1.0\n\n"); err != nil {
		return false
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "CONNECT"})
	if err != nil || response.StatusCode != http.StatusOK {
		return false
	}
	client := rpc.NewClient(conn)
	defer client.Close()
	return client.Call(method, args, reply) == nil
}
func coordinatorGone() bool {
	for i := 0; i < 3; i++ {
		time.Sleep(200 * time.Millisecond)
		conn, err := net.DialTimeout("unix", coordinatorSock(), time.Second)
		if err == nil {
			conn.Close()
			return false
		}
	}
	// The lab allows workers to infer completion when the coordinator exits.
	return true
}

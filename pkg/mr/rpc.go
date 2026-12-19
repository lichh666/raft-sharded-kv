package mr

import (
	"fmt"
	"os"
	"strconv"
)

type TaskKind int

const (
	TaskWait TaskKind = iota
	TaskMap
	TaskReduce
	TaskExit
)

type TaskRequest struct{}

// Exported fields are encoded by net/rpc's gob encoder.
type TaskReply struct {
	Kind    TaskKind
	ID      int
	Attempt int
	NReduce int
	Files   []string
}
type ReportArgs struct {
	Kind    TaskKind
	ID      int
	Attempt int
	Success bool
	Files   []string
}
type ReportReply struct{ Accepted bool }

func attemptPrefix(kind TaskKind, id, attempt, partition int) string {
	return fmt.Sprintf("mr-stage-%d-%d-%d-%d-", kind, id, attempt, partition)
}

// Preserve the socket convention of the original 2022 test script.
func coordinatorSock() string {
	return "/var/tmp/824-mr-" + strconv.Itoa(os.Getuid())
}

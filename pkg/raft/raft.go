package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"raft-sharded-kv/internal/labgob"
	"raft-sharded-kv/internal/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

type role int

const (
	follower role = iota
	candidate
	leader
)

const (
	heartbeatInterval = 100 * time.Millisecond
	appendRetryDelay  = 120 * time.Millisecond
	pollInterval      = 10 * time.Millisecond
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	state            role
	currentTerm      int
	votedFor         int
	electionDeadline time.Time

	log               []LogEntry // dummy entry at index 0 holds lastIncludedTerm
	lastIncludedIndex int
	lastIncludedTerm  int
	commitIndex       int
	lastApplied       int
	nextIndex         []int
	matchIndex        []int

	pendingSnapshot  []byte
	pendingSnapIndex int
	pendingSnapTerm  int

	lastAppend    []time.Time
	appendSeq     []uint64
	appendPending []bool
	sentCommit    []int

	applyCh    chan ApplyMsg
	applyReady chan struct{}
	done       chan struct{}
}

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) logIndex(index int) int {
	return index - rf.lastIncludedIndex
}

func (rf *Raft) logTerm(index int) int {
	return rf.log[index-rf.lastIncludedIndex].Term
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == leader && !rf.killed()
}

func (rf *Raft) encodeState() []byte {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	if e.Encode(rf.currentTerm) != nil ||
		e.Encode(rf.votedFor) != nil ||
		e.Encode(rf.lastIncludedIndex) != nil ||
		e.Encode(rf.lastIncludedTerm) != nil ||
		e.Encode(rf.log) != nil {
		return nil
	}
	return w.Bytes()
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	if data := rf.encodeState(); data != nil {
		rf.persister.SaveRaftState(data)
	}
}

func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	if data := rf.encodeState(); data != nil {
		rf.persister.SaveStateAndSnapshot(data, snapshot)
	}
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var lastIncludedIndex int
	var lastIncludedTerm int
	var entries []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil ||
		d.Decode(&entries) != nil {
		return
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	if len(entries) > 0 {
		rf.log = entries
		rf.log[0].Term = lastIncludedTerm
		rf.log[0].Command = nil
	} else {
		rf.log = []LogEntry{{Term: lastIncludedTerm}}
	}
	rf.commitIndex = lastIncludedIndex
	rf.lastApplied = lastIncludedIndex
}

// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// Your code here (2D).

	return true
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}
	offset := rf.logIndex(index)
	term := rf.log[offset].Term
	trimmed := make([]LogEntry, len(rf.log)-offset)
	copy(trimmed, rf.log[offset:])
	trimmed[0].Command = nil
	rf.log = trimmed
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.persistWithSnapshot(snapshot)
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if !rf.killed() && args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if rf.killed() || args.Term < rf.currentTerm {
		return
	}

	last := rf.lastLogIndex()
	lastTerm := rf.lastLogTerm()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= last)
	if upToDate && (rf.votedFor == -1 || rf.votedFor == args.CandidateId) {
		if rf.votedFor != args.CandidateId {
			rf.votedFor = args.CandidateId
			rf.persist()
		}
		rf.resetElectionDeadline()
		reply.VoteGranted = true
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0
	if rf.killed() || args.Term < rf.currentTerm {
		return
	}

	rf.stepDown(args.Term)
	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}

	startIndex := args.PrevLogIndex + 1
	entries := args.Entries
	if args.PrevLogIndex < rf.lastIncludedIndex {
		skip := rf.lastIncludedIndex - args.PrevLogIndex
		if skip > len(entries) {
			reply.Success = true
			return
		}
		if entries[skip-1].Term != rf.lastIncludedTerm {
			return
		}
		startIndex = rf.lastIncludedIndex + 1
		entries = entries[skip:]
	} else if rf.logTerm(args.PrevLogIndex) != args.PrevLogTerm {
		i := args.PrevLogIndex
		reply.ConflictTerm = rf.logTerm(i)
		for i > rf.lastIncludedIndex+1 && rf.logTerm(i-1) == reply.ConflictTerm {
			i--
		}
		reply.ConflictIndex = i
		return
	}

	logChanged := false
	for i, entry := range entries {
		index := startIndex + i
		if index > rf.lastLogIndex() || rf.logTerm(index) != entry.Term {
			rf.log = append(rf.log[:rf.logIndex(index)], entries[i:]...)
			logChanged = true
			break
		}
	}
	if logChanged {
		rf.persist()
	}

	// A follower's extra suffix may still conflict with the leader's log.
	commit := args.LeaderCommit
	if matched := args.PrevLogIndex + len(args.Entries); commit > matched {
		commit = matched
	}
	if commit > rf.commitIndex {
		rf.commitIndex = commit
		rf.notifyApplier()
	}
	reply.Success = true
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if rf.killed() || args.Term < rf.currentTerm {
		return
	}

	rf.stepDown(args.Term)
	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex || args.LastIncludedIndex <= rf.commitIndex {
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() && rf.logTerm(args.LastIncludedIndex) == args.LastIncludedTerm {
		offset := rf.logIndex(args.LastIncludedIndex)
		trimmed := make([]LogEntry, len(rf.log)-offset)
		copy(trimmed, rf.log[offset:])
		trimmed[0].Command = nil
		rf.log = trimmed
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex

	snap := append([]byte(nil), args.Data...)
	rf.persistWithSnapshot(snap)

	rf.pendingSnapshot = snap
	rf.pendingSnapIndex = args.LastIncludedIndex
	rf.pendingSnapTerm = args.LastIncludedTerm
	rf.notifyApplier()
}

// The calling goroutine holds rf.mu for the helpers that modify Raft state.
func (rf *Raft) resetElectionDeadline() {
	timeout := time.Duration(260+rand.Intn(200)) * time.Millisecond
	rf.electionDeadline = time.Now().Add(timeout)
}

func (rf *Raft) stepDown(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.state = follower
}

func (rf *Raft) startElection() {
	rf.state = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.persist()
	rf.resetElectionDeadline()
	args := RequestVoteArgs{rf.currentTerm, rf.me, rf.lastLogIndex(), rf.lastLogTerm()}
	votes := 1
	if votes > len(rf.peers)/2 {
		rf.becomeLeader()
		return
	}
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rf.sendRequestVote(peer, &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				return
			}
			if rf.state != candidate || rf.currentTerm != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > len(rf.peers)/2 {
				rf.becomeLeader()
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = leader
	last := rf.lastLogIndex()
	for peer := range rf.peers {
		rf.nextIndex[peer] = last + 1
		rf.matchIndex[peer] = 0
		rf.lastAppend[peer] = time.Time{}
		rf.appendPending[peer] = false
		rf.sentCommit[peer] = 0
	}
	rf.matchIndex[rf.me] = last
	rf.replicate(time.Now())
}

func (rf *Raft) replicate(now time.Time) {
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		rf.replicatePeer(peer, now)
	}
}

func (rf *Raft) replicatePeer(peer int, now time.Time) {
	elapsed := now.Sub(rf.lastAppend[peer])
	// Normally one RPC is in flight per follower. A delayed reply must
	// not stop heartbeats or prevent a reconnected follower from catching up.
	if rf.appendPending[peer] && elapsed < appendRetryDelay {
		return
	}
	next := rf.nextIndex[peer]
	if next <= rf.lastIncludedIndex {
		args := InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              rf.persister.ReadSnapshot(),
		}
		rf.lastAppend[peer] = now
		rf.appendPending[peer] = true
		rf.appendSeq[peer]++
		go rf.sendInstallSnapshot(peer, args, rf.appendSeq[peer])
		return
	}
	needCommit := rf.commitIndex > rf.sentCommit[peer]
	if next == rf.lastLogIndex()+1 && !needCommit && elapsed < heartbeatInterval {
		return
	}
	prevIndex := next - 1
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.logTerm(prevIndex),
		Entries:      append([]LogEntry(nil), rf.log[rf.logIndex(next):]...),
		LeaderCommit: rf.commitIndex,
	}
	rf.lastAppend[peer] = now
	rf.appendPending[peer] = true
	rf.appendSeq[peer]++
	go rf.sendAppendEntries(peer, args, rf.appendSeq[peer])
}

func (rf *Raft) sendInstallSnapshot(peer int, args InstallSnapshotArgs, seq uint64) {
	var reply InstallSnapshotReply
	if !rf.peers[peer].Call("Raft.InstallSnapshot", &args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		return
	}
	if rf.state != leader || args.Term != rf.currentTerm {
		return
	}

	if seq == rf.appendSeq[peer] {
		rf.appendPending[peer] = false
	}
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
		if rf.nextIndex[peer] <= args.LastIncludedIndex {
			rf.nextIndex[peer] = args.LastIncludedIndex + 1
		}
		if args.LastIncludedIndex > rf.sentCommit[peer] {
			rf.sentCommit[peer] = args.LastIncludedIndex
		}
		rf.advanceCommit(args.LastIncludedIndex)
	}
	// Immediately follow up with any entries after the snapshot.
	if rf.nextIndex[peer] <= rf.lastLogIndex() || rf.commitIndex > rf.sentCommit[peer] {
		rf.replicatePeer(peer, time.Now())
	}
}

func (rf *Raft) sendAppendEntries(peer int, args AppendEntriesArgs, seq uint64) {
	var reply AppendEntriesReply
	if !rf.peers[peer].Call("Raft.AppendEntries", &args, &reply) {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		return
	}
	if rf.state != leader || args.Term != rf.currentTerm {
		return
	}

	latest := seq == rf.appendSeq[peer]
	if latest {
		rf.appendPending[peer] = false
	}
	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		appliedCommit := args.LeaderCommit
		if appliedCommit > matched {
			appliedCommit = matched
		}
		if appliedCommit > rf.sentCommit[peer] {
			rf.sentCommit[peer] = appliedCommit
		}
		if matched > rf.matchIndex[peer] {
			rf.matchIndex[peer] = matched
			rf.nextIndex[peer] = matched + 1
			rf.advanceCommit(matched)
		}
		if rf.nextIndex[peer] <= rf.lastLogIndex() || rf.commitIndex > rf.sentCommit[peer] {
			rf.replicatePeer(peer, time.Now())
		}
		return
	}
	if !latest || args.PrevLogIndex <= rf.matchIndex[peer] {
		return
	}

	// Skip a whole conflicting term when possible instead of one entry at a time.
	next := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		start := args.PrevLogIndex - 1
		if start > rf.lastLogIndex() {
			start = rf.lastLogIndex()
		}
		for i := start; i >= rf.lastIncludedIndex; i-- {
			if rf.logTerm(i) == reply.ConflictTerm {
				next = i + 1
				break
			}
			if rf.logTerm(i) < reply.ConflictTerm {
				break
			}
		}
	}
	if next > args.PrevLogIndex {
		next = args.PrevLogIndex
	}
	if next < rf.matchIndex[peer]+1 {
		next = rf.matchIndex[peer] + 1
	}
	rf.nextIndex[peer] = next
	rf.replicatePeer(peer, time.Now())
}

func (rf *Raft) advanceCommit(newlyMatched int) {
	if newlyMatched > rf.lastLogIndex() {
		newlyMatched = rf.lastLogIndex()
	}
	// Acknowledging this index cannot create a new majority above it.
	for index := newlyMatched; index > rf.commitIndex; index-- {
		if index <= rf.lastIncludedIndex {
			break
		}
		// Committing an entry from this term also commits its preceding entries.
		if rf.logTerm(index) != rf.currentTerm {
			break
		}
		count := 0
		for _, matched := range rf.matchIndex {
			if matched >= index {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = index
			rf.notifyApplier()
			rf.replicate(time.Now())
			return
		}
	}
}

func (rf *Raft) notifyApplier() {
	select {
	case rf.applyReady <- struct{}{}:
	default:
	}
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.pendingSnapshot != nil {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnapshot,
				SnapshotTerm:  rf.pendingSnapTerm,
				SnapshotIndex: rf.pendingSnapIndex,
			}
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.done:
				return
			}
			continue
		}
		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
		}
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			select {
			case <-rf.applyReady:
			case <-rf.done:
				return
			}
			continue
		}
		rf.lastApplied++
		index := rf.lastApplied
		msg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.logIndex(index)].Command,
			CommandIndex: index,
		}
		rf.mu.Unlock()

		// The service may block on receive; never hold the Raft lock here.
		select {
		case rf.applyCh <- msg:
		case <-rf.done:
			return
		}
	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	index := rf.lastLogIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persist()
	rf.matchIndex[rf.me] = index
	if len(rf.peers) == 1 {
		rf.advanceCommit(index)
	} else {
		// Start replication immediately. Busy peers batch subsequent entries.
		rf.replicate(time.Now())
	}
	return index, rf.currentTerm, true
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.done)
	}
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		now := time.Now()
		if rf.state == leader {
			rf.replicate(now)
		} else if !now.Before(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
		time.Sleep(pollInterval)
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.state = follower
	rf.votedFor = -1
	rf.log = make([]LogEntry, 1)
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.lastAppend = make([]time.Time, len(peers))
	rf.appendSeq = make([]uint64, len(peers))
	rf.appendPending = make([]bool, len(peers))
	rf.sentCommit = make([]int, len(peers))
	rf.applyCh = applyCh
	rf.applyReady = make(chan struct{}, 1)
	rf.done = make(chan struct{})
	rf.resetElectionDeadline()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}

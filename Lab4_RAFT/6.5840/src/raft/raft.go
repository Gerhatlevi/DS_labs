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
	//	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
)

const (
	STATE_FOLLOWER = iota
	STATE_CANDIDATE
	STATE_LEADER
)

type LogEntry struct {
	Term    int
	Command interface{}
}

const (
	TimeOutMin  = 400
	TimeOutDiff = 300
	HeartBeat   = 150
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

	// These come from the paper for the ApplyMsg RPC. Not entirely positive we need these though?
	Term         uint64
	LeaderId     int
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []string
	LeaderCommit uint64

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (2A, 2B, 2C).
	state int

	log []*LogEntry

	electionDeadline time.Time
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	// NOTE: this is not self stabilizing and we can run into overflow here, we accept that in this basic implementation
	// all of the monotonically increasing values in the state can overflow and break this whole system
	//------------ Persistent State Variables ----------------
	currentTerm int
	votedFor    int // NOTE: use signed int here since ids are just indices into peers
	//-------------- Volatile State Variables ----------------
	commitIndex int
	lastApplied int
	//------------ Volatile Leader State Variables -----------
	nextIndex  []int
	matchIndex []int

	applyCh chan ApplyMsg
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Your code here (2A).
	return rf.currentTerm, rf.state == STATE_LEADER
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = STATE_FOLLOWER
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	lastIndex := len(rf.log) - 1
	lastTerm := 0

	if lastIndex >= 0 {
		lastTerm = rf.log[lastIndex].Term
	}

	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm &&
			args.LastLogIndex >= lastIndex)

	if (rf.votedFor == -1 ||
		rf.votedFor == args.CandidateId) && upToDate {

		rf.votedFor = args.CandidateId
		rf.electionDeadline = time.Now().Add(
			randomElectionTimeout(),
		)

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
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []*LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term       int
	Success    bool
	NextIndex  int
	MatchIndex int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.NextIndex = len(rf.log)

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.state = STATE_FOLLOWER

	rf.electionDeadline = time.Now().Add(
		randomElectionTimeout(),
	)

	reply.Term = rf.currentTerm

	if args.PrevLogIndex >= len(rf.log) {
		reply.NextIndex = len(rf.log)
		return
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := rf.log[args.PrevLogIndex].Term
		index := args.PrevLogIndex

		for index > 0 && rf.log[index-1].Term == conflictTerm {
			index--
		}

		reply.NextIndex = index
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i

		if index >= len(rf.log) {
			break
		}

		if rf.log[index].Term != entry.Term {
			rf.log = rf.log[:index]
			break
		}
	}

	existing := args.PrevLogIndex + 1

	for i := 0; i < len(args.Entries); i++ {
		index := existing + i

		if index >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i])
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		lastIndex := len(rf.log) - 1

		rf.commitIndex = min(args.LeaderCommit, lastIndex)
	}

	reply.Success = true
	reply.NextIndex = len(rf.log)
	reply.MatchIndex = len(rf.log) - 1
}

func (rf *Raft) sendAppendEntries(
	server int,
	args *AppendEntriesArgs,
	reply *AppendEntriesReply,
) bool {
	return rf.peers[server].Call(
		"Raft.AppendEntries",
		args,
		reply,
	)
}

func randomElectionTimeout() time.Duration {
	return time.Duration(
		TimeOutMin+rand.Intn(TimeOutDiff),
	) * time.Millisecond
}

func (rf *Raft) startElection() {
	votes := 1
	majority := len(rf.peers)/2 + 1

	rf.mu.Lock()

	if rf.killed() || rf.state == STATE_LEADER || time.Now().Before(rf.electionDeadline) {
		rf.mu.Unlock()
		return
	}

	rf.state = STATE_CANDIDATE
	rf.currentTerm++
	rf.votedFor = rf.me
	term := rf.currentTerm

	rf.electionDeadline = time.Now().Add(
		randomElectionTimeout(),
	)

	lastIndex := len(rf.log) - 1
	lastTerm := 0

	if lastIndex >= 0 {
		lastTerm = rf.log[lastIndex].Term
	}

	rf.mu.Unlock()

	if votes >= majority {
		rf.mu.Lock()
		if rf.state == STATE_CANDIDATE && rf.currentTerm == term {
			rf.becomeLeaderLocked()
			go rf.HeartBeatsRoutine()
		}
		rf.mu.Unlock()
		return
	}

	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			}

			reply := RequestVoteReply{}

			ok := rf.sendRequestVote(
				server,
				&args,
				&reply,
			)

			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.state = STATE_FOLLOWER
				rf.votedFor = -1
				return
			}

			if rf.state != STATE_CANDIDATE ||
				rf.currentTerm != term {
				return
			}

			if reply.VoteGranted {
				votes++

				if votes >= majority {
					rf.becomeLeaderLocked()
					go rf.HeartBeatsRoutine()
				}
			}
		}(server)
	}
}

func (rf *Raft) HeartBeatsRoutine() {
	rf.mu.Lock()

	if rf.state != STATE_LEADER || rf.killed() {
		rf.mu.Unlock()
		return
	}

	term := rf.currentTerm
	rf.mu.Unlock()

	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		go func(server int) {
			rf.mu.Lock()

			if rf.state != STATE_LEADER ||
				rf.currentTerm != term {
				rf.mu.Unlock()
				return
			}

			next := rf.nextIndex[server]

			if next < 1 {
				next = 1
			}

			if next > len(rf.log) {
				next = len(rf.log)
			}

			prevIndex := next - 1

			entries := make(
				[]*LogEntry,
				len(rf.log[next:]),
			)

			copy(entries, rf.log[next:])

			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     rf.me,
				PrevLogIndex: prevIndex,
				PrevLogTerm:  rf.log[prevIndex].Term,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}

			rf.mu.Unlock()

			reply := AppendEntriesReply{}

			ok := rf.sendAppendEntries(
				server,
				&args,
				&reply,
			)

			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.state = STATE_FOLLOWER
				rf.votedFor = -1
				return
			}

			if rf.state != STATE_LEADER ||
				rf.currentTerm != term {
				return
			}

			if reply.Success {
				match := args.PrevLogIndex + len(args.Entries)

				if match > rf.matchIndex[server] {
					rf.matchIndex[server] = match
				}

				rf.nextIndex[server] =
					rf.matchIndex[server] + 1

				rf.updateCommitIndex()
			} else {
				rf.nextIndex[server] = reply.NextIndex

				if rf.nextIndex[server] < 1 {
					rf.nextIndex[server] = 1
				}
			}
		}(server)
	}
}

func (rf *Raft) updateCommitIndex() {
	for index := len(rf.log) - 1; index > rf.commitIndex; index-- {
		if rf.log[index].Term != rf.currentTerm {
			continue
		}

		count := 1

		for peer := range rf.peers {
			if peer != rf.me &&
				rf.matchIndex[peer] >= index {
				count++
			}
		}

		if count > len(rf.peers)/2 {
			rf.commitIndex = index
			break
		}
	}
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()

		if rf.lastApplied < rf.commitIndex {
			rf.lastApplied++

			index := rf.lastApplied
			entry := rf.log[index]

			msg := ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: index,
			}

			rf.mu.Unlock()

			rf.applyCh <- msg
		} else {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = STATE_LEADER

	lastIndex := len(rf.log)

	for i := range rf.peers {
		rf.nextIndex[i] = lastIndex
		rf.matchIndex[i] = 0
	}

	rf.matchIndex[rf.me] = lastIndex - 1
	rf.nextIndex[rf.me] = lastIndex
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

	if rf.state != STATE_LEADER || rf.killed() {
		return -1, rf.currentTerm, false
	}

	term := rf.currentTerm

	rf.log = append(rf.log, &LogEntry{
		Term:    term,
		Command: command,
	})

	index := len(rf.log) - 1

	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	rf.updateCommitIndex()
	go rf.HeartBeatsRoutine()

	return index, term, true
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
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (2A)
		// Check if a leader election should be started.

		rf.mu.Lock()
		state := rf.state
		expired := time.Now().After(
			rf.electionDeadline,
		)

		rf.mu.Unlock()

		if state == STATE_LEADER {
			rf.HeartBeatsRoutine()
		} else {
			if expired {
				rf.startElection()
			}
		}

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		time.Sleep(50 * time.Millisecond)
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
	rf.applyCh = applyCh

	// NOTE: we will need to load from persistent storage later
	rf.currentTerm = 0
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.votedFor = -1
	rf.state = STATE_FOLLOWER

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	rf.log = []*LogEntry{
		{Term: 0, Command: nil},
	}

	rf.electionDeadline = time.Now().Add(
		randomElectionTimeout(),
	)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}

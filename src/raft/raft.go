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

	"encoding/gob"
	"log"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 3D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
func init() {
	gob.Register(logtntry{})
}

type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 3D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}
type logtntry struct {
	Term    int32
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu               sync.Mutex          // Lock to protect shared access to this peer's state  锁保护共享变量
	peers            []*labrpc.ClientEnd // RPC end points of all peers 告诉有几个节点
	persister        *Persister          // Object to hold this peer's persisted state 持久化状态Persister是在其他文件里定义的结构体
	me               int                 // this peer's index into peers[] 节点自己的序号，不用给自己发送
	dead             int32               // set by Kill() 节点是否死掉了
	status           string
	currentTerm      int32
	logindex         int32 //日志索引
	vote             bool
	heart            bool
	votecounter      int   //计数器
	votedFor         int32 //投给谁 vote冲突记得去掉一个
	applymsy         chan ApplyMsg
	CommandIndex     int32
	leadermatchindex int32
	matchindex       []int32
	lastapply        int32
	timeout          int32
	log              []logtntry //切片
	preindex         []int32
	preterm          []int32
	matchstatus      []int32
	half             int32
	followermatch    []int32
	stateCh          chan struct{} //状态检查通道

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool = false
	rf.mu.Lock()
	if rf.status == "leader" {
		isleader = true
	}
	term = int(rf.currentTerm)
	rf.mu.Unlock()
	// Your code here (3A).
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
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
	// Your code here (3C).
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
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	ID               int
	Term             int32
	Lognext          int32
	Vote             bool
	Leadermatchindex int32
	Finallogterm     int32
	// Your data here (3A, 3B).
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	ID      int
	Vote    bool
	Term    int32
	Votefor int32
	// Your data here (3A).
}
type AppendEntries struct {
	Leaderterm         int32
	Preindex           int32
	Preterm            int32
	Leaderlognext      int32
	Leadermatchindex   int32
	Leaderapplycounter int32
	Prelogentry        logtntry
	Matchstatus        int32
	Delete             bool
	Quickcopy          bool
	Copy               []logtntry
}
type AppendEntriesReplay struct {
	Followerterm         int32
	Followerlognext      int32
	Followerlognextterm  int32
	Followerlognextlen   int32
	Lastindex            int32
	Lasttrem             int32
	Applylogindex        int32
	Applylogindexcounter int32
	Apply                bool
	PASS                 bool
}

func (rf *Raft) becomeFollower(term int32) {
	rf.status = "follower"
	rf.votecounter = 0
	if term > rf.currentTerm {
		rf.vote = false
		rf.votedFor = -1
	}
	rf.heart = false
	select {
	case rf.stateCh <- struct{}{}:
	default:
	}
	if term > rf.currentTerm {
		rf.currentTerm = term
	}
}

func (rf *Raft) becomeleader() {
	rf.status = "leader"
	for start := rf.CommandIndex; start <= rf.logindex; start++ {
		rf.matchindex[start] = 1
	}
	rf.leadermatchindex = rf.CommandIndex
	for i := range rf.followermatch {
		rf.followermatch[i] = rf.leadermatchindex
	}
	select {
	case rf.stateCh <- struct{}{}:
	default:
	}
	for i := 0; i < len(rf.peers); i++ {
		rf.preindex[i] = rf.logindex
		rf.preterm[i] = rf.log[rf.logindex].Term
	}
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Votefor = int32(len(rf.peers)) + 1
	reply.ID = rf.me
	reply.Vote = false
	reply.Term = rf.currentTerm
	if args.Term > rf.currentTerm { //任期大的，肯定没投票
		rf.becomeFollower(args.Term)
		if args.Finallogterm > rf.log[len(rf.log)-1].Term { //比日志任期
			rf.vote = true
			rf.heart = true
			rf.votedFor = int32(args.ID)
			reply.Votefor = int32(args.ID)
			reply.Vote = true
			reply.Term = args.Term
		} else if args.Finallogterm == rf.log[len(rf.log)-1].Term { //相等比日志长度
			if args.Lognext >= rf.logindex {
				rf.vote = true
				reply.Vote = true
				rf.heart = true
				rf.votedFor = int32(args.ID)
				reply.Votefor = int32(args.ID)
				reply.Term = args.Term
			} else {
				rf.vote = false
			}
		} else { //小的一定反对
			reply.Vote = false
			rf.vote = false
		}
	} else if args.Term == rf.currentTerm { //同任期比，
		if rf.status == "leader" {
			return
		}
		if args.ID == int(rf.votedFor) { //先看投没投，投的是不是这个RPC请求者
			reply.Votefor = int32(args.ID)
			reply.Vote = true
		} else if rf.vote {
			reply.Vote = false
		} else if args.Finallogterm > rf.log[len(rf.log)-1].Term { //没投比日志任期
			rf.vote = true
			rf.heart = true
			rf.votedFor = int32(args.ID)
			reply.Votefor = int32(args.ID)
			reply.Term = args.Term
			reply.Vote = true
		} else if args.Finallogterm == rf.log[len(rf.log)-1].Term { //相等比日志长度
			if args.Lognext >= rf.logindex {
				rf.vote = true
				reply.Vote = true
				rf.heart = true
				rf.votedFor = int32(args.ID)
				reply.Votefor = int32(args.ID)
				reply.Term = args.Term
			} else {
				rf.vote = false
			}
		} else { //小的一定反对
			reply.Vote = false
			rf.vote = false
		}
	} else { //任期小一定反对
		reply.Vote = false
	}
	return //总体是一个大的IF else,只能走一条路径，走完走总体的退出
	// Your code here (3A, 3B).
}
func (rf *Raft) findidex(index int, term int, searchlen int) int {
	start := sort.Search(searchlen, func(j int) bool {
		return int(rf.log[j].Term) >= term
	})
	end := sort.Search(searchlen, func(j int) bool {
		return int(rf.log[j].Term) > term
	})
	// strat 是第一个 >= targetTerm 的索引
	for ; start <= end-1; start++ {
		if start == index {
			return start
		}
	}
	return -1
}
func (rf *Raft) AppendEntries(args *AppendEntries, reply *AppendEntriesReplay) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Followerterm = rf.currentTerm
	if args.Leaderterm >= rf.currentTerm {
		rf.leadermatchindex = args.Leadermatchindex
	}
	reply.Followerlognextterm = rf.log[len(rf.log)-1].Term
	reply.Followerlognextlen = int32(len(rf.log))
	reply.Followerlognext = rf.logindex
	reply.Lastindex = rf.logindex
	reply.Apply = true
	if args.Delete == true && args.Leaderterm == rf.currentTerm {
		rf.becomeFollower(args.Leaderterm)
		log.Printf("node %d delete  ", rf.me)
		rf.log = rf.log[:rf.CommandIndex+1]
		rf.logindex = rf.CommandIndex
		reply.Lastindex = rf.CommandIndex
		return
	}
	if args.Quickcopy == true && args.Leaderterm == rf.currentTerm {
		rf.becomeFollower(args.Leaderterm)
		log.Printf("node %d quick  ", rf.me)
		if rf.logindex < args.Leaderlognext {
			if rf.logindex != args.Preindex || rf.log[rf.logindex].Term != args.Preterm {
				reply.Apply = false
				reply.Lastindex = rf.logindex
				reply.Lasttrem = rf.log[rf.logindex].Term
				return
			}
			part := args.Copy
			//log.Printf("node  addlen %d  ", len(args.Copy))
			rf.log = append(rf.log, part...)
			rf.logindex = args.Leaderlognext
			reply.Lastindex = rf.logindex
		}
		return
	}

	if args.Leaderterm < rf.currentTerm {
		return
	}
	if args.Leaderterm == rf.currentTerm && rf.status == "leader" {

		rf.becomeFollower(args.Leaderterm)
		rf.heart = true
		return
	} else if rf.logindex == args.Leaderlognext && args.Preterm == rf.log[len(rf.log)-1].Term { //空心跳
		rf.becomeFollower(args.Leaderterm)
		rf.heart = true
		return
	} else {
		rf.becomeFollower(args.Leaderterm)
		reply.Apply = false
		reply.Lastindex = rf.logindex
		reply.Lasttrem = rf.log[rf.logindex].Term
		if len(rf.log) > int(args.Leaderlognext) && rf.log[args.Leaderlognext].Term != args.Preterm {
			rf.log = rf.log[:args.Leaderlognext+1]
			rf.logindex = int32(len(rf.log)) - 1
			reply.Lastindex = rf.logindex
			reply.Lasttrem = rf.log[args.Leaderlognext].Term
		}
		return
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
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}
func (rf *Raft) sendAppendEntries(server int, args *AppendEntries, reply *AppendEntriesReplay) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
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
	index := -1
	term := -1
	isLeader := true
	rf.mu.Lock()
	if rf.status != "leader" {
		rf.mu.Unlock()
		isLeader = false
		return index, term, isLeader
	} else {
		rf.logindex++

		term = int(rf.currentTerm)
		index = int(rf.logindex)
		newentry := logtntry{
			Term:    rf.currentTerm,
			Command: command,
		}
		rf.matchindex[rf.logindex] = 1
		rf.log = append(rf.log, newentry)
		rf.mu.Unlock()

	}

	// Your code here (3B).

	return index, term, isLeader
}
func (rf *Raft) applyCh() {
	for rf.killed() == false {
		rf.mu.Lock()
		if rf.status == "leader" {
			maxCommit := rf.leadermatchindex
			for n := rf.leadermatchindex + 1; n <= rf.logindex; n++ {
				if rf.matchindex[n] >= rf.half && rf.log[n].Term == rf.currentTerm {
					maxCommit = n
				}
			}
			if maxCommit > rf.leadermatchindex {
				rf.leadermatchindex = maxCommit
			}
			for rf.CommandIndex < rf.leadermatchindex {
				rf.CommandIndex++
				msg := ApplyMsg{
					CommandValid: true,
					Command:      rf.log[rf.CommandIndex].Command,
					CommandIndex: int(rf.CommandIndex),
				}
				rf.mu.Unlock()
				rf.applymsy <- msg
				rf.mu.Lock()
			}
		} else {
			if rf.leadermatchindex > int32(rf.CommandIndex) && rf.leadermatchindex <= rf.logindex {
				rf.CommandIndex++
				msg := ApplyMsg{
					CommandValid: true,
					Command:      rf.log[rf.CommandIndex].Command,
					CommandIndex: int(rf.CommandIndex),
				}
				rf.mu.Unlock()
				rf.applymsy <- msg
				rf.mu.Lock()
			}
		}
		rf.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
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
func (rf *Raft) startElection() {
	rf.mu.Lock()
	Term := rf.currentTerm
	Lognext := rf.logindex
	ID := rf.me
	finalterm := rf.log[len(rf.log)-1].Term
	rf.votecounter = 1
	rf.mu.Unlock()
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(temp int, term int32, Lognex int32, ID int, finalterm int32) {
			var args RequestVoteArgs
			args.Term = Term
			args.Lognext = Lognext
			args.ID = ID
			args.Finallogterm = finalterm
			var reply RequestVoteReply
			ok := rf.sendRequestVote(temp, &args, &reply)
			//log.Printf("node %d seed to %d %t", rf.me, temp, ok)
			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.mu.Unlock()
				return
			}
			if rf.currentTerm == reply.Term && ok && rf.status == "candidate" {
				//log.Printf("node %d vote  %d", temp, rf.me)
				if reply.Votefor == int32(rf.me) {
					rf.votecounter++
					//log.Printf("node %d have %d  ", rf.me, rf.votecounter)
				}
				if rf.votecounter >= int(rf.half) {
					rf.heart = true
					//log.Printf("node %d become leader", rf.me)
					rf.becomeleader()
					rf.mu.Unlock()
					rf.Heartbeating()
					return
				}
				rf.mu.Unlock()
			} else {
				rf.mu.Unlock()
			}

		}(i, Term, Lognext, ID, finalterm) //发送rpc终点

	} //迭代器终点
}
func (rf *Raft) Preterm(i int32) (p int32) {
	if i <= 0 || i >= int32(len(rf.log)) {
		return 0
	} else {
		return rf.log[i].Term

	}
}
func (rf *Raft) Prelogentry(i int32) (p logtntry) {
	if i <= 0 || i >= int32(len(rf.log)) {
		var empty logtntry
		return empty

	} else {
		return rf.log[i]

	}
}
func (rf *Raft) Package(startlocal int32, tonode int) bool {
	ok := false
	counter := 0
	for ok == false && counter <= 5 {
		rf.mu.Lock()
		if startlocal > rf.logindex {
			rf.mu.Unlock()
			return false
		}
		var args AppendEntries
		args.Delete = false
		args.Quickcopy = true
		args.Copy = rf.log[startlocal:]
		args.Leaderterm = rf.currentTerm
		args.Leaderlognext = rf.logindex
		args.Leadermatchindex = rf.leadermatchindex
		args.Preindex = startlocal - 1
		args.Preterm = rf.Preterm(startlocal - 1)
		rf.mu.Unlock()
		var reply AppendEntriesReplay

		tem := rf.sendAppendEntries(tonode, &args, &reply)
		ok = tem
		rf.mu.Lock()
		if reply.Followerterm > rf.currentTerm {
			rf.becomeFollower(reply.Followerterm)
			rf.mu.Unlock()
			return false
		}
		rf.mu.Unlock()
		counter++
	}
	return ok
}
func (rf *Raft) Heartbeating() {
	for temp := range rf.peers {
		if temp == rf.me {
			continue
		}
		go func(i int) {
			var args AppendEntries
			rf.mu.Lock()
			args.Leaderterm = rf.currentTerm
			args.Delete = false
			args.Quickcopy = false
			args.Leaderlognext = rf.logindex
			args.Preindex = rf.preindex[i]
			args.Preterm = rf.Preterm(rf.logindex)
			args.Leaderapplycounter = rf.matchindex[rf.preindex[i]]
			args.Leadermatchindex = rf.leadermatchindex
			rf.mu.Unlock()
			var reply AppendEntriesReplay
			pass := rf.sendAppendEntries(i, &args, &reply)
			rf.mu.Lock()
			log.Printf("leaderindex %d  ", rf.logindex+1)
			if reply.Followerterm > rf.currentTerm {
				rf.becomeFollower(reply.Followerterm)
				rf.mu.Unlock()
				return
			}
			if reply.Apply != true && pass == true {
				//log.Printf("TO find %d %d", reply.Lastindex, reply.Lasttrem)

				ans := rf.findidex(int(reply.Lastindex), int(reply.Lasttrem), len(rf.log))
				if ans == -1 {
					log.Printf("node %d not find ", rf.me)
					var args AppendEntries
					args.Delete = true
					args.Leadermatchindex = rf.leadermatchindex
					args.Leaderterm = rf.currentTerm
					var reply AppendEntriesReplay
					rf.mu.Unlock()
					ok := rf.sendAppendEntries(i, &args, &reply)
					if ok == false {
						return
					}
					rf.mu.Lock()
					if reply.Followerterm > rf.currentTerm {
						rf.becomeFollower(reply.Followerterm)
						rf.mu.Unlock()
						return
					} //删完了
					rf.mu.Unlock()
					start := reply.Lastindex + 1
					okpkg := rf.Package(start, i) //打包发送
					rf.mu.Lock()
					if okpkg {
						rf.preindex[i] = rf.logindex
					}
					rf.mu.Unlock()
					return //复制成了
				} else {
					log.Printf("node %d  find %d,  leaderlen %d", rf.me, ans, len(rf.log))
					rf.mu.Unlock()
					okpkg := rf.Package(int32(ans+1), i)
					rf.mu.Lock()
					if okpkg {
						rf.preindex[i] = rf.logindex
						rf.preterm[i] = rf.Preterm(rf.preindex[i] - 1)
					}
					rf.mu.Unlock()
					return
				}
			} else if reply.Followerterm == rf.currentTerm {
				if reply.Lastindex > rf.followermatch[i] {
					for start := rf.followermatch[i]; start <= reply.Lastindex; start++ {
						rf.matchindex[start]++
						rf.followermatch[i] = reply.Lastindex
					}
				}
				rf.mu.Unlock()
				return
			} else {
				rf.mu.Unlock()
				return
			}
		}(temp)
	}
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		if rf.status == "leader" {
			//log.Printf("node %d strat heating", rf.me)
			//log.Printf("node %d leader term", rf.currentTerm)
			rf.mu.Unlock()
			for {
				rf.mu.Lock()
				if rf.status != "leader" {
					rf.mu.Unlock()
					break
				}
				rf.mu.Unlock()
				rf.Heartbeating()
				if rf.killed() {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
		} else {
			rf.mu.Unlock()
		}
		// pause for a random amount of time between 50 and 350
		// milliseconds.

		for {
			if rf.killed() {
				break
			}
			rf.mu.Lock()
			if rf.status == "follower" || rf.status == "candidate" {
				rf.timeout = int32(100 + (rand.Int63() % 400))
				timeout := time.Duration(rf.timeout) * time.Millisecond
				rf.mu.Unlock()
			emptyLoop:
				for {
					select {
					case <-rf.stateCh:
					default:
						break emptyLoop
					}
				}
				select {
				case <-rf.stateCh:
				case <-time.After(timeout):
					rf.mu.Lock()
					rf.status = "candidate"
					rf.currentTerm++
					rf.votecounter = 0
					rf.vote = true
					rf.votedFor = int32(rf.me)
					//log.Printf("node %d beacome candidate", rf.me)
					rf.mu.Unlock()
					rf.startElection()
				}
			} else {
				rf.mu.Unlock()
				break
			}

		}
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
	if len(rf.peers)%2 == 0 {
		rf.half = int32(len(rf.peers))/2 + 1
	} else {
		rf.half = int32(len(rf.peers))/2 + 1
	}
	rf.mu.Lock()
	rf.stateCh = make(chan struct{}, 1)
	rf.currentTerm = 0
	rf.heart = false
	rf.vote = false
	rf.votedFor = int32(len(rf.peers)) + 1
	rf.logindex = 0
	rf.CommandIndex = 0
	rf.leadermatchindex = 0
	rf.preindex = make([]int32, len(rf.peers))
	rf.preterm = make([]int32, len(rf.peers))
	rf.followermatch = make([]int32, len(rf.peers))
	rf.matchstatus = make([]int32, len(rf.peers))
	rf.log = []logtntry{{Term: 0, Command: nil}}
	rf.matchindex = make([]int32, 1000000)
	rf.becomeFollower(rf.currentTerm)
	rf.votecounter = 0
	rf.applymsy = applyCh
	rf.mu.Unlock()
	// Your initialization code here (3A, 3B, 3C).
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.applyCh()
	go rf.ticker()
	// 在 Make 函数返回之前添加

	return rf
}

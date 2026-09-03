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

	"bytes"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"

	"6.5840/labgob"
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
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
	Trem         int32

	// For 3D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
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
	heart            bool
	votecounter      int   //计数器
	votedFor         int32 //投给谁
	timeout          int32
	stateCh          chan struct{}
	madianCh         chan int32
	applymsg         chan ApplyMsg
	commitindex      int32
	log              []ApplyMsg
	lastapply        int32
	preindex         []int32
	pretrem          []int32
	matchindex       []int32
	leadermatchindex int32
	Rcp              []int32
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
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int32
	var votedFor int32
	var log []ApplyMsg
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		return
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log

	}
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
	ID        int
	Term      int32
	Lastindex int32
	Lastterm  int32
	Votefor   bool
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
	Leaderterm       int32
	Leaderlognext    int32
	Leadermatchindex int32
	Preterm          int32
	Preindex         int32
	Entry            []ApplyMsg
	Rcp              int32
}
type AppendEntriesReplay struct {
	Followerterm int32
	Matchindex   int32
	Followerlen  int32
	Accpet       bool
	Firstindex   int32
	Xterm        int32
	Xindex       int32
	Rcpreply     int32
}

func (rf *Raft) becomeFollower(term int32) {
	rf.status = "follower"
	rf.votecounter = 0
	rf.heart = false
	select {
	case rf.stateCh <- struct{}{}:
	default:
	}
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = int32(len(rf.peers)) + 1
		rf.persist()
	}
}

func (rf *Raft) becomeleader() {
	rf.status = "leader"

	for i := 0; i < len(rf.peers); i++ {
		rf.preindex[i] = int32(len(rf.log))
		rf.pretrem[i] = rf.lastlogtrem()
		rf.matchindex[i] = 0
	}
	rf.matchindex[rf.me] = int32(len(rf.log)) - 1
	select {
	case rf.stateCh <- struct{}{}:
	default:
	}
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Votefor = int32(len(rf.peers)) + 1
	if args.Term < rf.currentTerm { //这条路径返回后会把任期小的候选者重置为跟随者，直接返回安全且重置计数器
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term) //把自己更新为新任期，这是合法的操作也很安全，重置了选票
		reply.Term = rf.currentTerm
	}
	if rf.votedFor != int32(len(rf.peers))+1 { //已经投过了
		if rf.votedFor == int32(args.ID) { //投的是请求的，先判断现在还满不满足条件再判断,直接走空进下面的判断即可,同时这一票也不应该放
		} else {
			return
		}
	}
	sendlastterm := args.Lastterm
	sendlen := args.Lastindex
	if sendlastterm > rf.lastlogtrem() || (sendlastterm == rf.lastlogtrem() && sendlen >= int32(len(rf.log)-1)) {
		//最后一条任期大，认为更新，同任期，谁长认为更新
		reply.Votefor = int32(args.ID)
		rf.votedFor = int32(args.ID)
		rf.persist()
	}
	// Your code here (3A, 3B).
}
func (rf *Raft) lastlogtrem() (i int32) {
	return rf.log[len(rf.log)-1].Trem
}
func (rf *Raft) AppendEntries(args *AppendEntries, reply *AppendEntriesReplay) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Followerterm = rf.currentTerm
	reply.Accpet = true
	reply.Rcpreply = args.Rcp
	if args.Leaderterm < rf.currentTerm { //直接返回，让对面退位
		return
	}
	if args.Leaderterm > rf.currentTerm { //遇见高任期
		reply.Accpet = false
		rf.becomeFollower(args.Leaderterm) //更新任期，继续往下走
		reply.Followerterm = rf.currentTerm
	}
	if args.Leaderterm == rf.currentTerm && rf.status == "leader" { //守卫防脑裂
		reply.Accpet = false
		rf.votedFor = int32(len(rf.peers) + 1)
		rf.heart = true
		rf.becomeFollower(args.Leaderterm)
		return
	}
	if args.Preindex > int32(len(rf.log)) && args.Leaderterm == rf.currentTerm { //预期的比要短，日志是正确的
		reply.Accpet = false
		reply.Xterm = -1                       //论文的标准做法
		reply.Followerlen = int32(len(rf.log)) //将对应长度返回给leader用来修正preindex
		rf.becomeFollower(args.Leaderterm)
		return
	} else if args.Preindex-1 <= int32(len(rf.log))-1 && args.Leaderterm == rf.currentTerm && args.Preterm != rf.log[args.Preindex-1].Trem { //有这条日志但是任期对不上冲突日志
		reply.Accpet = false
		reply.Xterm = rf.log[args.Preindex-1].Trem                        //提交冲突任期
		reply.Xindex = int32(rf.findstart(int(reply.Xterm), len(rf.log))) //以及这个任期的起点
		reply.Followerlen = int32(len(rf.log))
		rf.becomeFollower(args.Leaderterm)
		return
	} else if args.Preindex-1 <= int32(len(rf.log))-1 && args.Leaderterm == rf.currentTerm && args.Preterm == rf.log[args.Preindex-1].Trem { //匹配上，并且是这个任期的leader
		reply.Accpet = true
		cut := args.Preindex
		if cut <= rf.commitindex {
			cut = rf.commitindex + 1
		}
		if cut > int32(len(rf.log)) {
			cut = int32(len(rf.log))
		} //cut钳制，不能截去已经提交的部分，但是一般也不会有错误，还适用于比leader长的日志
		rf.log = rf.log[:cut]
		if rf.lastapply >= int32(len(rf.log)) {
			rf.lastapply = int32(len(rf.log)) - 1
		}
		if rf.commitindex >= int32(len(rf.log)) {
			rf.commitindex = int32(len(rf.log)) - 1
		} //同理截取部分不能改变lastapply和commitindex
		entryStart := 0
		if args.Preindex < cut {
			entryStart = int(cut - args.Preindex)
		}
		if entryStart < len(args.Entry) {
			rf.log = append(rf.log, args.Entry[entryStart:]...)
		} //直接在本次加回来
		rf.persist()
		reply.Matchindex = int32(len(rf.log)) - 1
		rf.becomeFollower(args.Leaderterm)
		target := args.Leadermatchindex
		if target > int32(len(rf.log))-1 {
			target = int32(len(rf.log)) - 1
		}
		if rf.commitindex < target && rf.log[target].Trem == rf.currentTerm { // 只能提交本任期的日志
			rf.commitindex = target
		}
		rf.persist()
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
		term = int(rf.currentTerm)
		index = len(rf.log)
		newentry := ApplyMsg{
			Trem:    rf.currentTerm,
			Command: command,
		}
		rf.log = append(rf.log, newentry)   //客户端加日志
		rf.matchindex[rf.me] = int32(index) //更新leader自己的已有日志
		rf.persist()
		rf.mu.Unlock()

	}

	// Your code here (3B).

	return index, term, isLeader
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
	rf.status = "candidate"
	rf.currentTerm++
	rf.votedFor = int32(rf.me)
	rf.persist()
	Term := rf.currentTerm
	ID := rf.me
	rf.votecounter = 1
	Lastterm := rf.log[len(rf.log)-1].Trem
	Lastindex := len(rf.log) - 1
	rf.mu.Unlock() //这里不推荐检查了，刚放锁，而且在发RPC里加锁有竞态 ,只在放锁进函数的时候检查
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(temp int, term int32, ID int, Lastindex int, Lastterm int32) {
			var args RequestVoteArgs
			args.Term = Term
			args.ID = ID
			args.Lastindex = int32(Lastindex)
			args.Lastterm = Lastterm
			var reply RequestVoteReply
			ok := rf.sendRequestVote(temp, &args, &reply)
			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.mu.Unlock()
				return
			}
			if rf.currentTerm == reply.Term && ok && rf.status == "candidate" {
				if reply.Votefor == int32(rf.me) {
					rf.votecounter++
				}
				if rf.votecounter >= len(rf.peers)/2+1 {
					rf.heart = true
					rf.becomeleader()
					rf.mu.Unlock()
					rf.Heartbeating()
					return
				}
				rf.mu.Unlock()
			} else {
				rf.mu.Unlock()
			}

		}(i, Term, ID, Lastindex, Lastterm) //发送rpc终点

	} //迭代器终点
}

func (rf *Raft) findstart(term int, searchlen int) int {
	start := sort.Search(searchlen, func(j int) bool {
		return int(rf.log[j].Trem) >= term
	})
	return start
}
func (rf *Raft) Heartbeating() {
	for temp := range rf.peers {
		if temp == rf.me {
			continue
		}
		go func(i int) {
			var args AppendEntries
			rf.mu.Lock()
			rf.Rcp[i]++
			args.Rcp = rf.Rcp[i]
			args.Leadermatchindex = rf.commitindex //leader分发已提交的日志索引
			args.Leaderterm = rf.currentTerm
			args.Leaderlognext = int32(len(rf.log) - 1)
			args.Preterm = rf.pretrem[i]
			args.Preindex = rf.preindex[i]
			entry := make([]ApplyMsg, len(rf.log)-int(args.Preindex))
			copy(entry, rf.log[args.Preindex:])
			args.Entry = entry
			rf.mu.Unlock()
			var reply AppendEntriesReplay
			ok := rf.sendAppendEntries(i, &args, &reply)
			rf.mu.Lock()
			if reply.Followerterm > rf.currentTerm { //leader的任期没有对方高，退位
				rf.becomeFollower(reply.Followerterm) //退位
				rf.persist()
				rf.mu.Unlock()
				return
			}
			if rf.status != "leader" || rf.currentTerm != reply.Followerterm { //没有过滤旧任期的回复
				rf.mu.Unlock()
				return
			}
			if ok != true || reply.Rcpreply != rf.Rcp[i] { //过滤旧的RPC回复
				rf.mu.Unlock()
				return
			}
			if reply.Accpet && reply.Followerterm == rf.currentTerm { //不管期间有没有新日志,，如果有新日志我们会把新日志传进去，同时，使其自己更新，没有就发送空日志,这两个量不会更新
				if rf.matchindex[i] < reply.Matchindex {
					rf.matchindex[i] = reply.Matchindex //记录对应的值,大于保留原来的值不用变
				}
				if rf.matchindex[i] > int32(len(rf.log))-1 { //不能交的比leader还长
					rf.matchindex[i] = int32(len(rf.log)) - 1
				}
				rf.preindex[i] = rf.matchindex[i] + 1 //按预期发总是没错的，虽然会增大RPC大小，这里的preindex[i]不会超出leader本身大小
				if rf.preindex[i] >= 1 {
					rf.pretrem[i] = rf.log[rf.preindex[i]-1].Trem
				}
				rf.matchindex[rf.me] = int32(len(rf.log)) - 1 //把自己也加进去
				match := make([]int32, len(rf.matchindex))
				copy(match, rf.matchindex)
				sort.Slice(match, func(i, j int) bool {
					return match[i] < match[j]
				})
				madian := match[len(rf.matchindex)/2]
				if madian < 0 || madian >= int32(len(rf.log)) {
					rf.mu.Unlock()
					return
				}
				if rf.commitindex < madian && rf.log[madian].Trem == rf.currentTerm { //同理leader也只能提交本任期的日志
					rf.commitindex = madian
				}
				rf.mu.Unlock()
				return
			} else if reply.Accpet != true && reply.Followerterm == rf.currentTerm {
				if reply.Xterm == -1 {
					nextIdx := reply.Followerlen
					if nextIdx < 1 {
						nextIdx = 1
					}
					if nextIdx > int32(len(rf.log)) {
						nextIdx = int32(len(rf.log))
					}
					rf.preindex[i] = nextIdx
					rf.pretrem[i] = rf.log[rf.preindex[i]-1].Trem //下次走args.Preindex-1 <= int32(len(rf.log))-1路线，直接对齐,这里不用保护因为不会直接把Followerlen传进来了
					if rf.matchindex[i] > rf.preindex[i] {        //避免虚高的matchindex[i]
						rf.matchindex[i] = rf.preindex[i] - 1
						if rf.matchindex[i] < 0 {
							rf.matchindex[i] = 0
						}
					}
					rf.mu.Unlock()
					return
				} else { // 冲突日志的处理
					var nextIdx int32
					if int(reply.Xindex) < len(rf.log) && rf.log[reply.Xindex].Trem == reply.Xterm {
						nextIdx = reply.Xindex + 1
					} else {
						nextIdx = reply.Xindex
					}
					if nextIdx < 1 {
						nextIdx = 1
					}
					if nextIdx > int32(len(rf.log)) {
						nextIdx = int32(len(rf.log))
					}
					rf.preindex[i] = nextIdx
					if rf.matchindex[i] >= rf.preindex[i] {
						rf.matchindex[i] = rf.preindex[i] - 1
					}
					if rf.preindex[i] == 1 {
						rf.pretrem[i] = 0
					} else {
						rf.pretrem[i] = rf.log[rf.preindex[i]-1].Trem
					}
					rf.mu.Unlock()
					return
				}
			}
			rf.mu.Unlock()
			return
		}(temp)
	}
}
func (rf *Raft) applyCh() {
	for !rf.killed() {
		rf.mu.Lock()
		lastApplied := rf.lastapply
		commitIndex := rf.commitindex
		rf.mu.Unlock()

		for lastApplied < commitIndex {
			idx := lastApplied + 1 // 要发送的索引，先不修改 rf.last
			rf.mu.Lock()
			if idx >= int32(len(rf.log)) {
				rf.mu.Unlock()
				break
			}
			msg := ApplyMsg{
				CommandValid: true,
				Command:      rf.log[idx].Command,
				CommandIndex: int(idx),
			}
			rf.mu.Unlock()
			sent := false
			for !sent && !rf.killed() {
				select {
				case rf.applymsg <- msg:
					sent = true // 发送成功
				case <-time.After(50 * time.Millisecond):
				}
			}
			if rf.killed() {
				return
			}
			rf.mu.Lock()
			if rf.lastapply < idx {
				rf.lastapply = idx
			}
			rf.mu.Unlock()
			lastApplied = idx
		}
		time.Sleep(20 * time.Millisecond)
	}
}
func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		if rf.status == "leader" {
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
				rf.timeout = int32(150 + (rand.Int63() % 150))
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
					rf.startElection() //所有投票逻辑全在投票函数中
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
	rf.mu.Lock()
	rf.status = "follower"
	rf.matchindex = make([]int32, len(rf.peers))
	rf.preindex = make([]int32, len(rf.peers))
	rf.pretrem = make([]int32, len(rf.peers))
	rf.Rcp = make([]int32, len(rf.peers))
	rf.leadermatchindex = 0
	rf.applymsg = applyCh
	rf.commitindex = 0
	rf.stateCh = make(chan struct{}, 1)
	rf.madianCh = make(chan int32, 1)
	rf.currentTerm = 0
	rf.heart = false
	rf.votedFor = int32(len(rf.peers)) + 1
	rf.log = []ApplyMsg{{Trem: 0, Command: nil}}
	rf.votecounter = 0
	rf.mu.Unlock()
	// Your initialization code here (3A, 3B, 3C).
	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	time.Sleep(100 * time.Millisecond)
	go rf.applyCh()
	// 在 Make 函数返回之前添加

	return rf
}

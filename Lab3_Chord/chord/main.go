package main

import (
	"crypto/sha1"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const FingerTableSize = 160 //number of bits in hash
const m = 160               // Keysize in bits, from the paper's notation
var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(m), nil)

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	IpAddr string
	IpPort int
	ID     *big.Int
}

type Node struct {
	//TODO mu
	mu          sync.RWMutex
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef
	NextFinger  int
	Files       map[string]string
}

type FindSuccessorRequest struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Found bool
	Node  NodeRef
}

type NotifyRequest struct {
	Node NodeRef
}

type Empty struct{}

type PingReply struct {
	Alive bool
}

type NodeReply struct {
	Node NodeRef
}

type GetFileRequest struct {
	Filename string
}

type GetFileReply struct {
	Found    bool
	Contents string
}

type StoreFileRequest struct {
	Filename string
	Contents string
}

type StoreFileReply struct {
	Success bool
}

func (n *Node) GetFile(req GetFileRequest, reply *GetFileReply) error {
	contents, exists := n.Files[req.Filename]

	reply.Found = exists
	reply.Contents = contents

	return nil
}

// Finds the Node which is the closest to id but still below it
// Returns true if this Node is that, else it calls closestPrecedingNode
func (n *Node) findSuccessor(id *big.Int) (bool, NodeRef) {
	if len(n.Successors) == 0 {
		return false, n.SelfRef
	}

	successor := n.Successors[0]

	// ID belongs to (self, successor]
	if between(id, n.SelfRef.ID, successor.ID, true) {
		return true, successor
	}

	// ID is not in this node's immediate range.
	// Return a node closer to the target.
	next := n.closestPrecedingNode(id)

	return false, next
}

// closestPrecedingNode returns the closest known node
// that precedes id on the Chord ring.
func (n *Node) closestPrecedingNode(id *big.Int) NodeRef {
	// Search finger table from highest index to lowest.
	// We do not care about fingertable 0
	for i := len(n.FingerTable) - 1; i >= 1; i-- {
		finger := n.FingerTable[i]

		if finger.ID == nil {
			continue
		}

		// Check whether finger is in (self, id).
		if between(finger.ID, n.SelfRef.ID, id, false) {
			return finger
		}
	}

	// If no suitable finger was found, use the successor.
	if len(n.Successors) > 0 {
		return n.Successors[0]
	}

	// If there is no successor, this node is alone in the ring.
	return n.SelfRef
}

// find iteratively searches the Chord ring for the successor of id.
// It starts at the given node and follows referrals until the owner is found.
func (n *Node) find(id *big.Int, start NodeRef) (NodeRef, error) {
	current := start

	const maxSteps = 256

	for i := 0; i < maxSteps; i++ {
		var reply FindSuccessorReply

		request := FindSuccessorRequest{
			ID: id,
		}

		err := call(
			current.IpAddr,
			current.IpPort,
			"Chord.FindSuccessor",
			request,
			&reply,
		)

		if err != nil {
			return NodeRef{}, fmt.Errorf(
				"lookup failed contacting %s: %w",
				current.IpAddr,
				err,
			)
		}

		if reply.Found {
			return reply.Node, nil
		}

		nextNode := reply.Node

		if nextNode.ID == nil {
			return NodeRef{}, fmt.Errorf(
				"node %s returned an invalid referral",
				current.IpAddr,
			)
		}

		if nextNode.IpAddr == current.IpAddr {
			return NodeRef{}, fmt.Errorf(
				"lookup stalled at node %s",
				current.IpAddr,
			)
		}

		current = nextNode
	}

	return NodeRef{}, fmt.Errorf(
		"lookup failed: exceeded maximum of %d steps",
		maxSteps,
	)
}

func (n *Node) FindSuccessor(req FindSuccessorRequest, reply *FindSuccessorReply) error {
	found, next := n.findSuccessor(req.ID)

	reply.Found = found
	reply.Node = next

	return nil
}

func (n *Node) GetPredecessor(req Empty, reply *NodeReply) error {
	if n.Predecessor == nil {
		reply.Node = NodeRef{}
	} else {
		reply.Node = *n.Predecessor
	}

	return nil
}

// Verifies immadiate successor, if that has a better predecessor than that will be n's new immadiate successor
func (n *Node) stabilize() {
	if len(n.Successors) == 0 {
		return
	}

	successor := n.Successors[0]

	var reply NodeReply

	err := call(
		successor.IpAddr,
		successor.IpPort,
		"Chord.GetPredecessor",
		Empty{},
		&reply,
	)

	if err != nil {
		return
	}

	candidate := reply.Node

	if candidate.ID != nil &&
		between(candidate.ID, n.SelfRef.ID, successor.ID, false) {

		n.Successors[0] = candidate
		successor = candidate
	}

	var ignored Empty

	_ = call(
		successor.IpAddr,
		successor.IpPort,
		"Chord.Notify",
		NotifyRequest{Node: n.SelfRef},
		&ignored,
	)
}

func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

// idk from docs
func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)

	return new(big.Int).Mod(sum, hashMod)
}

// inclusive vs exclusive for lookups
func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	} else {
		return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
	}
}

// Updates predecessor if the candidate is more correct than current
func (n *Node) notify(candidate NodeRef) {
	if n.Predecessor == nil {
		pred := candidate
		n.Predecessor = &pred
		return
	}

	if between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		pred := candidate
		n.Predecessor = &pred
	}
}

// Creates empty ring with 1 node initialized to null or itself
func (n *Node) create(r int) {
	n.Predecessor = nil
	n.NextFinger = 0

	n.Successors = make([]NodeRef, r)
	for i := 0; i < r; i++ {
		n.Successors[i] = n.SelfRef
	}

	n.FingerTable = make([]NodeRef, FingerTableSize+1)
	for i := 1; i <= FingerTableSize; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}

// New node joins looks for its successor and sets everything to it
func (n *Node) join(bootstrap NodeRef, r int) error {
	n.Predecessor = nil
	n.NextFinger = 0

	request := FindSuccessorRequest{
		ID: n.SelfRef.ID,
	}

	var reply FindSuccessorReply

	err := call(
		bootstrap.IpAddr,
		bootstrap.IpPort,
		"Chord.FindSuccessor",
		request,
		&reply,
	)

	if err != nil {
		return fmt.Errorf("could not join ring: %w", err)
	}

	if !reply.Found {
		return fmt.Errorf("bootstrap node could not find our successor")
	}

	n.Successors = make([]NodeRef, r)
	for i := 0; i < r; i++ {
		n.Successors[i] = reply.Node
	}

	n.FingerTable = make([]NodeRef, FingerTableSize+1)
	for i := 1; i <= FingerTableSize; i++ {
		n.FingerTable[i] = reply.Node
	}

	fmt.Printf("Joined ring. Successor: %s:%d\n",
		reply.Node.IpAddr, reply.Node.IpPort)

	return nil
}

// Increments the fixing finger and finds that key's successor
func (n *Node) fixFingers() {
	n.NextFinger++

	if n.NextFinger > FingerTableSize {
		n.NextFinger = 1
	}

	targetID := jump(n.SelfRef.ID, n.NextFinger)

	successor, err := n.find(targetID, n.SelfRef)
	if err != nil {
		log.Println("Could not fix finger:", err)
		return
	}

	n.FingerTable[n.NextFinger] = successor
}

// Pings predecessor wheter its still alive or nah
func (n *Node) checkPredecessor() {
	if n.Predecessor == nil {
		return
	}

	predecessor := *n.Predecessor

	var reply PingReply

	err := call(
		predecessor.IpAddr,
		predecessor.IpPort,
		"Chord.Ping",
		Empty{},
		&reply,
	)

	if err != nil || !reply.Alive {
		n.Predecessor = nil
	}
}

// hash filename, finds it and gets its content
func (n *Node) Lookup(filename string) error {
	key := hashString(filename)

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return err
	}

	var reply GetFileReply

	err = call(
		owner.IpAddr,
		owner.IpPort,
		"Chord.GetFile",
		GetFileRequest{Filename: filename},
		&reply,
	)

	if err != nil {
		return fmt.Errorf("could not retrieve file: %w", err)
	}

	if !reply.Found {
		return fmt.Errorf("file %q was not found", filename)
	}

	fmt.Printf("Owner ID: %s\n", owner.ID.Text(16))
	fmt.Printf("Owner IP: %s\n", owner.IpAddr)
	fmt.Printf("Owner Port: %d\n", owner.IpPort)
	fmt.Printf("File Contents:\n%s\n", reply.Contents)

	return nil
}

// Stores file on given node
func (n *Node) ReceiveFile(req StoreFileRequest, reply *StoreFileReply) error {
	if n.Files == nil {
		n.Files = make(map[string]string)
	}

	n.Files[req.Filename] = req.Contents
	reply.Success = true

	return nil
}

// hash file, locates it and stores it
func (n *Node) StoreFile(path string) error {
	contents, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("could not read file: %w", err)
	}

	filename := filepath.Base(path)

	key := hashString(filename)

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return err
	}

	request := StoreFileRequest{
		Filename: filename,
		Contents: string(contents),
	}

	var reply StoreFileReply

	err = call(
		owner.IpAddr,
		owner.IpPort,
		"Chord.ReceiveFile",
		request,
		&reply,
	)

	if err != nil {
		return fmt.Errorf("could not upload file: %w", err)
	}

	if !reply.Success {
		return fmt.Errorf("file upload failed")
	}

	fmt.Printf("Stored %s at %s:%d\n",
		filename, owner.IpAddr, owner.IpPort)

	return nil
}

func printNodeInfo(node NodeRef) {
	id := "<nil>"
	if node.ID != nil {
		id = node.ID.Text(16)
	}

	fmt.Printf("ID: %s | IP: %s | Port: %d\n",
		id, node.IpAddr, node.IpPort)
}

func sameNode(a, b NodeRef) bool {
	if a.IpAddr != b.IpAddr || a.IpPort != b.IpPort {
		return false
	}

	if a.ID == nil || b.ID == nil {
		return a.ID == nil && b.ID == nil
	}

	return a.ID.Cmp(b.ID) == 0
}

func (n *Node) PrintState() {
	fmt.Println("\n========== MY NODE ==========")
	printNodeInfo(n.SelfRef)

	fmt.Println("\n========== STORED FILES ==========")

	filenames := make([]string, 0, len(n.Files))
	for filename := range n.Files {
		filenames = append(filenames, filename)
	}

	sort.Strings(filenames)

	if len(filenames) == 0 {
		fmt.Println("No files stored.")
	} else {
		for _, filename := range filenames {
			fmt.Println(filename)
		}
	}

	fmt.Println("\n========== SUCCESSOR LIST ==========")

	for i, successor := range n.Successors {
		if i > 0 && sameNode(successor, n.Successors[i-1]) {
			continue
		}

		fmt.Printf("Successor %d: ", i+1)
		printNodeInfo(successor)
	}

	fmt.Println("\n========== FINGER TABLE ==========")

	for i := 1; i < len(n.FingerTable); i++ {
		finger := n.FingerTable[i]

		if i > 1 && sameNode(finger, n.FingerTable[i-1]) {
			continue
		}

		fmt.Printf("Finger %d: ", i)
		printNodeInfo(finger)
	}

	fmt.Println("\n==============================")
}

// Networking Stuff, partly from previous lab
func call(IpAddr string, IpPort int, method string, request interface{}, reply interface{}) error {
	address := net.JoinHostPort(IpAddr, fmt.Sprintf("%d", IpPort))

	client, err := rpc.DialHTTP("tcp", address)
	if err != nil {
		return err
	}
	defer client.Close()

	return client.Call(method, request, reply)
}

func (n *Node) server() error {
	if err := rpc.RegisterName("Chord", n); err != nil {
		return err
	}

	rpc.HandleHTTP()
	address := net.JoinHostPort(
		n.SelfRef.IpAddr,
		fmt.Sprintf("%d", n.SelfRef.IpPort),
	)

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	return http.Serve(listener, nil)
}

func (n *Node) Ping(req Empty, reply *PingReply) error {
	reply.Alive = true
	return nil
}

func main() {
	// handle the command line arguments for Chord
	var ipAddr = flag.String("a", "", "The IP address that the Chord client will bind to, as well as advertise to other nodes. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified.")
	var ipPort = flag.Int("p", 0, "The port that the Chord client will bind to and listen on. Represented as a base-10 integer. Must be specified.")
	var chordIp = flag.String("ja", "", "The IP address of the machine running a Chord node. The Chord client will join this node’s ring. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified if --jp is specified.")
	var chordPort = flag.Int("jp", 0, "The port that an existing Chord node is bound to and listening on. The Chord client will join this node’s ring. Represented as a base-10 integer. Must be specified if --ja is specified.")
	var stabilizeMs = flag.Int("ts", 1, "The time in milliseconds between invocations of ‘stabilize’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var fixFingersMs = flag.Int("tff", 1, "The time in milliseconds between invocations of ‘fix fingers’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var checkPredecessorMs = flag.Int("tcp", 1, "The time in milliseconds between invocations of ‘check predecessor’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var numSuccessors = flag.Int("r", 1, "The number of successors maintained by the Chord client. Represented as a base-10 integer. Must be a value in the range of [1,32].")
	var clientID = flag.String("i", "", "The identifier (ID) assigned to the Chord client which will override the ID computed by the SHA1 sum of the client’s IP address and port number. If not given, uses the hash of the concatenated ip and port '<ip>:<port>''.")
	flag.Parse()

	if *ipAddr == "" {
		log.Fatal("-a ipAddress must be provided")
	}
	if *ipPort == 0 {
		log.Fatal("-p ipPort must be provided")
	}
	if (*chordIp != "" && *chordPort == 0) || (*chordIp == "" && *chordPort != 0) {
		log.Fatal("-ja and -jp must both be specified together")
	}
	if *stabilizeMs < 1 || *stabilizeMs > 60000 {
		log.Fatal("-ts must be in range [1,60000]")
	}
	if *fixFingersMs < 1 || *fixFingersMs > 60000 {
		log.Fatal("-tff must be in range [1,60000]")
	}
	if *checkPredecessorMs < 1 || *checkPredecessorMs > 60000 {
		log.Fatal("-tcp must be in range [1,60000]")
	}
	if *numSuccessors < 1 || *numSuccessors > 32 {
		log.Fatal("-r must be in range [1,32]")
	}
	if *clientID == "" {
		addrString := fmt.Sprintf("%s:%d", *ipAddr, *ipPort)
		sha1sum := sha1.Sum([]byte(addrString))
		*clientID = fmt.Sprintf("%x", sha1sum)
	}
}

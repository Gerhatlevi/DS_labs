package main

import (
	"fmt"
	"math/big"
	"net"
	"sort"
	"sync"
)

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	IpAddr string
	IpPort int
	ID     *big.Int
}

type JoinTransferReply struct {
	Files []StoreFileRequest
}

type JoinTransferRequest struct {
	Node NodeRef
}

func (n *NodeRef) Address() string {
	return net.JoinHostPort(n.IpAddr, fmt.Sprintf("%d", n.IpPort))
}

type Node struct {
	mu            sync.RWMutex
	SelfRef       NodeRef
	Successors    []NodeRef
	Predecessor   *NodeRef
	FilesNameHash map[string]*big.Int
	FilesContent  map[string][]byte
	FingerTable   []NodeRef
	NextFinger    int

	// used for the Kademlia implementation, if specified
	IsKademlia bool
	KBuckets   map[int][]NodeRef
	MaxBucket  int
}

// Creates empty ring with 1 node initialized to null or itself
func (n *Node) create(r int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.Predecessor = nil
	n.NextFinger = 0

	n.Successors = make([]NodeRef, r)
	for i := 0; i < r; i++ {
		n.Successors[i] = n.SelfRef
	}

	// only use FingerTable in base chord implementation
	if !n.IsKademlia {
		n.FingerTable = make([]NodeRef, FingerTableSize+1)
		for i := 1; i <= FingerTableSize; i++ {
			n.FingerTable[i] = n.SelfRef
		}
	}
}

// Called by a node that is joining immediately (space wise) before this node.
func (n *Node) JoinTransfer(req JoinTransferRequest, reply *JoinTransferReply) error {
	n.mu.Lock()

	joiningNode := req.Node

	var predecessorID *big.Int
	if n.Predecessor == nil {
		predecessorID = n.SelfRef.ID
	} else {
		predecessorID = n.Predecessor.ID
	}

	for filename, fileID := range n.FilesNameHash {
		if fileID == nil {
			continue
		}

		if between(fileID, predecessorID, joiningNode.ID, true) {
			contents, ok := n.FilesContent[filename]
			if !ok {
				continue
			}

			var clonedHash *big.Int
			if fileID != nil {
				clonedHash = new(big.Int).Set(fileID)
			}

			reply.Files = append(reply.Files, StoreFileRequest{
				Filename: filename,
				Hash:     clonedHash,
				Contents: append([]byte(nil), contents...),
			})
		}
	}

	pred := joiningNode
	n.Predecessor = &pred

	n.mu.Unlock()

	if n.IsKademlia {
		n.addToBucket(joiningNode)
	}

	return nil
}

// New node joins looks for its successor and sets everything to it
func (n *Node) join(bootstrap NodeRef, r int) error {
	succNode, err, _ := n.find(n.SelfRef.ID, bootstrap)
	if err != nil {
		return fmt.Errorf("could not join ring: %w", err)
	}

	var transferReply JoinTransferReply

	err = call(
		succNode,
		"Chord.JoinTransfer",
		JoinTransferRequest{Node: n.SelfRef},
		&transferReply,
	)
	if err != nil {
		return fmt.Errorf("could not retrieve files from successor: %w", err)
	}

	n.mu.Lock()

	n.Predecessor = nil
	n.NextFinger = 0

	n.Successors = make([]NodeRef, r)
	n.Successors[0] = succNode

	var listReply SuccessorListReply
	var remoteSuccessors []NodeRef
	if !succNode.sameNode(n.SelfRef) {
		if err := call(succNode, "Chord.GetSuccessorList", Empty{}, &listReply); err == nil {
			remoteSuccessors = listReply.Successors
		}
	}

	for _, cand := range remoteSuccessors {
		if len(n.Successors) >= r {
			break
		}
		n.Successors = appendUniqueNode(n.Successors, cand)
	}

	for len(n.Successors) < r {
		n.Successors = append(n.Successors, n.Successors[len(n.Successors)-1])
	}

	// we only use FingerTable for base Chord implementation
	if !n.IsKademlia {
		n.FingerTable = make([]NodeRef, FingerTableSize+1)
		for i := 1; i <= FingerTableSize; i++ {
			n.FingerTable[i] = succNode
		}
	}

	for _, file := range transferReply.Files {
		n.receiveFile(file)
	}

	n.mu.Unlock()

	if n.IsKademlia {
		n.addToBucket(succNode)

		for _, contact := range remoteSuccessors {
			n.addToBucket(contact)
		}
	}

	return nil
}

// printNodeInfo is a nice helper function for pretty printing a node
func (node *NodeRef) printNodeInfo() {
	id := "<nil>"
	if node.ID != nil {
		id = node.ID.Text(16)
	}

	fmt.Printf("ID: %s | IP: %s | Port: %d\n",
		id, node.IpAddr, node.IpPort)
}

// sameNode is a very useful function that compares a node b with the
// provided NodeRef a for this function.
func (a *NodeRef) sameNode(b NodeRef) bool {
	if a.IpAddr != b.IpAddr || a.IpPort != b.IpPort {
		return false
	}

	if a.ID == nil || b.ID == nil {
		return a.ID == nil && b.ID == nil
	}

	return a.ID.Cmp(b.ID) == 0
}

// PrintState is a nice printer function to demonstrate correctness when running
// the Chord nodes which should get called as a command PrintState.
func (n *Node) PrintState() {
	n.mu.Lock()
	defer n.mu.Unlock()

	fmt.Println("\n========== MY NODE ==========")
	n.SelfRef.printNodeInfo()

	fmt.Println("========== STORED FILES ==========")

	filenames := make([]string, 0, len(n.FilesContent))
	for filename := range n.FilesContent {
		filenames = append(filenames, filename)
	}

	sort.Strings(filenames)

	if len(filenames) == 0 {
		fmt.Println("No files stored.")
	} else {
		for _, filename := range filenames {
			if hash, ok := n.FilesNameHash[filename]; ok && hash != nil {
				fmt.Printf("%s (%s)\n", filename, hash.Text(16))
			} else {
				fmt.Println(filename)
			}
		}
	}

	fmt.Println("========== PREDECESSOR ==========")

	if n.Predecessor != nil {
		n.Predecessor.printNodeInfo()
	}

	fmt.Println("========== SUCCESSOR LIST ==========")

	for i, successor := range n.Successors {
		if i > 0 && successor.sameNode(n.Successors[i-1]) {
			continue
		}

		fmt.Printf("Successor %d: ", i+1)
		successor.printNodeInfo()
	}

	if n.IsKademlia {
		fmt.Println("========== K-BUCKETS ==========")
		for i, bucket := range n.KBuckets {
			if len(bucket) == 0 {
				continue
			}

			fmt.Printf("Bucket %d (%d/%d contacts):\n", i, len(bucket), K)

			for j, contact := range bucket {
				fmt.Printf("  Contact %d: ", j+1)
				contact.printNodeInfo()
			}
		}
	} else {
		fmt.Println("========== FINGER TABLE ==========")

		for i := 1; i < len(n.FingerTable); i++ {
			finger := n.FingerTable[i]

			if i > 1 && finger.sameNode(n.FingerTable[i-1]) {
				continue
			}

			fmt.Printf("Finger %d: ", i)
			finger.printNodeInfo()
		}
	}

	fmt.Println("==============================")
}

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

type JoinTransferRequest struct {
	Node NodeRef
}

type JoinTransferReply struct {
	Files []StoreFileRequest
}

func (n *NodeRef) Address() string {
	return net.JoinHostPort(n.IpAddr, fmt.Sprintf("%d", n.IpPort))
}

type Node struct {
	mu          sync.RWMutex
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef
	NextFinger  int
	Files       map[string][]byte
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

	n.FingerTable = make([]NodeRef, FingerTableSize+1)
	for i := 1; i <= FingerTableSize; i++ {
		n.FingerTable[i] = n.SelfRef
	}
}

// Called by a node that is joining immediately before this node.
func (n *Node) JoinTransfer(req JoinTransferRequest, reply *JoinTransferReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	joiningNode := req.Node

	var predecessorID *big.Int

	if n.Predecessor == nil {
		if len(n.Successors) == 0 ||
			!n.Successors[0].sameNode(n.SelfRef) {
			return fmt.Errorf("successor has no known predecessor")
		}

		predecessorID = n.SelfRef.ID
	} else {
		predecessorID = n.Predecessor.ID
	}

	if n.Predecessor != nil &&
		!between(joiningNode.ID, predecessorID, n.SelfRef.ID, false) {
		return fmt.Errorf("joining node is not in our predecessor interval")
	}

	for filename, contents := range n.Files {
		fileID := hashString(filename)

		if between(fileID, predecessorID, joiningNode.ID, true) {
			reply.Files = append(reply.Files, StoreFileRequest{
				Filename: filename,
				Contents: append([]byte(nil), contents...),
			})
		}
	}

	pred := joiningNode
	n.Predecessor = &pred

	return nil
}

// New node joins looks for its successor and sets everything to it
func (n *Node) join(bootstrap NodeRef, r int) error {
	succNode, err := n.find(n.SelfRef.ID, bootstrap)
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
	for i := 0; i < r; i++ {
		n.Successors[i] = succNode
	}

	n.FingerTable = make([]NodeRef, FingerTableSize+1)
	for i := 1; i <= FingerTableSize; i++ {
		n.FingerTable[i] = succNode
	}

	for _, file := range transferReply.Files {
		n.receiveFile(file)
	}

	n.mu.Unlock()

	return nil
}

func (node *NodeRef) printNodeInfo() {
	id := "<nil>"
	if node.ID != nil {
		id = node.ID.Text(16)
	}

	fmt.Printf("ID: %s | IP: %s | Port: %d\n",
		id, node.IpAddr, node.IpPort)
}

func (a *NodeRef) sameNode(b NodeRef) bool {
	if a.IpAddr != b.IpAddr || a.IpPort != b.IpPort {
		return false
	}

	if a.ID == nil || b.ID == nil {
		return a.ID == nil && b.ID == nil
	}

	return a.ID.Cmp(b.ID) == 0
}

func (n *Node) PrintState() {
	n.mu.Lock()
	defer n.mu.Unlock()

	fmt.Println("\n========== MY NODE ==========")
	n.SelfRef.printNodeInfo()

	fmt.Println("========== STORED FILES ==========")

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

	fmt.Println("========== FINGER TABLE ==========")

	for i := 1; i < len(n.FingerTable); i++ {
		finger := n.FingerTable[i]

		if i > 1 && finger.sameNode(n.FingerTable[i-1]) {
			continue
		}

		fmt.Printf("Finger %d: ", i)
		finger.printNodeInfo()
	}

	fmt.Println("==============================")
}

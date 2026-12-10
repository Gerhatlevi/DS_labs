package main

import (
	"log"
)

type Empty struct{}

type Success struct {
	Success bool
}

type PingRequest struct {
	Token  string
	Sender NodeRef
}

type PingReply struct {
	Alive bool
	Token string
}

type NotifyRequest struct {
	Node NodeRef
}

type NodeReply struct {
	Node NodeRef
}

type SuccessorListReply struct {
	Successors []NodeRef
}

func (n *Node) GetSuccessorList(req Empty, reply *SuccessorListReply) error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	reply.Successors = append(
		[]NodeRef(nil),
		n.Successors...,
	)

	return nil
}

func appendUniqueNode(nodes []NodeRef, candidate NodeRef) []NodeRef {
	if candidate.ID == nil {
		return nodes
	}

	for _, existing := range nodes {
		if existing.sameNode(candidate) {
			return nodes
		}
	}

	return append(nodes, candidate)
}

func (n *Node) checkGiven(candidate NodeRef) bool {
	if candidate.ID == nil {
		return false
	}

	if candidate.sameNode(n.SelfRef) {
		return true
	}

	request := PingRequest{generateRandomToken(), n.SelfRef}
	var reply PingReply

	err := call(
		candidate,
		"Chord.Ping",
		&request,
		&reply,
	)
	if err == nil && reply.Token != request.Token {
		log.Printf("Failed token check from ping request!")
	}

	return err == nil && reply.Alive
}

func (n *Node) GetPredecessor(req Empty, reply *NodeReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor == nil {
		reply.Node = NodeRef{}
	} else {
		reply.Node = *n.Predecessor
	}

	return nil
}

// Verifies immediate successor, if that has a better predecessor than that will be n's new immediate successor
func (n *Node) stabilize() bool {
	//log.Print("stabilizing")
	n.mu.RLock()

	oldSuccessors := append(
		[]NodeRef(nil),
		n.Successors...,
	)

	var predecessor *NodeRef
	if n.Predecessor != nil {
		pred := *n.Predecessor
		predecessor = &pred
	}

	r := len(n.Successors)
	self := n.SelfRef

	n.mu.RUnlock()

	if r == 0 {
		return false
	}

	// 1. Find the first reachable successor.
	successor := self

	for _, candidate := range oldSuccessors {
		if candidate.ID == nil || candidate.sameNode(self) {
			continue
		}

		if n.checkGiven(candidate) {
			successor = candidate
			break
		}
	}

	// 2. Check whether our successor has a closer predecessor that should be our successor
	if successor.sameNode(self) {
		if predecessor != nil &&
			!predecessor.sameNode(self) &&
			between(
				predecessor.ID,
				self.ID,
				self.ID,
				false,
			) &&
			n.checkGiven(*predecessor) {

			successor = *predecessor
		}
	} else {
		var reply NodeReply

		err := call(
			successor,
			"Chord.GetPredecessor",
			Empty{},
			&reply,
		)

		if err == nil {
			candidate := reply.Node

			if candidate.ID != nil &&
				!candidate.sameNode(self) &&
				between(
					candidate.ID,
					self.ID,
					successor.ID,
					false,
				) &&
				n.checkGiven(candidate) {

				successor = candidate
			}
		}
	}

	// 3. Get the successor's successor list.
	var remoteSuccessors []NodeRef

	if successor.sameNode(self) {
		remoteSuccessors = oldSuccessors
	} else {
		var reply SuccessorListReply

		err := call(
			successor,
			"Chord.GetSuccessorList",
			Empty{},
			&reply,
		)

		if err == nil {
			remoteSuccessors = reply.Successors
		}
	}

	// 4. Construct our new successor list.
	newSuccessors := []NodeRef{successor}

	if r > 1 {
		for _, candidate := range remoteSuccessors {
			if !candidate.sameNode(self) {
				newSuccessors = appendUniqueNode(
					newSuccessors,
					candidate,
				)

				if len(newSuccessors) >= r {
					break
				}
			}
		}
	}

	//fallback
	for _, candidate := range oldSuccessors {
		if len(newSuccessors) >= r {
			break
		}

		if candidate.sameNode(self) {
			continue
		}

		if n.checkGiven(candidate) {
			newSuccessors = appendUniqueNode(
				newSuccessors,
				candidate,
			)
		}
	}

	if len(newSuccessors) == 0 {
		newSuccessors = append(newSuccessors, self)
	}

	for len(newSuccessors) < r {
		last := newSuccessors[len(newSuccessors)-1]
		newSuccessors = append(newSuccessors, last)
	}

	// 5. Update our local successor list.
	n.mu.Lock()
	n.Successors = newSuccessors
	n.mu.Unlock()

	// 6. Notify our new immediate successor.
	if successor.sameNode(self) {
		n.repairReplicas()
		return true
	}

	var reply Success

	err := call(
		successor,
		"Chord.Notify",
		NotifyRequest{Node: self},
		&reply,
	)

	n.repairReplicas()

	if err != nil {
		log.Printf(
			"Could not notify successor %s: %v",
			successor.Address(),
			err,
		)
		return false
	}

	return true
}

// Updates predecessor if the candidate is more correct than current
func (n *Node) Notify(req NotifyRequest, reply *Success) error {
	candidate := req.Node
	reply.Success = false

	n.mu.Lock()
	if n.Predecessor == nil {
		pred := candidate
		n.Predecessor = &pred
		reply.Success = true
		n.mu.Unlock()
		return nil
	} else if n.Predecessor.sameNode(candidate) {
		reply.Success = true
		n.mu.Unlock()
		return nil
	}

	if between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		pred := candidate
		n.Predecessor = &pred
		reply.Success = true
	}
	n.mu.Unlock()

	if n.IsKademlia {
		n.addToBucket(candidate)
	}

	return nil
}

// Increments the fixing finger and finds that key's successor
func (n *Node) fixFingers() bool {
	n.mu.Lock()

	n.NextFinger++

	if n.NextFinger > FingerTableSize {
		// using 1-indexing here like in the paper
		n.NextFinger = 1
	}

	targetID := jump(n.SelfRef.ID, n.NextFinger)

	n.mu.Unlock()
	successor, err := n.find(targetID, n.SelfRef)
	if err != nil {
		//log.Println("Could not fix finger:", err)
		return false
	}

	n.mu.Lock()
	n.FingerTable[n.NextFinger] = successor
	n.mu.Unlock()
	return false
}

// Pings predecessor whether its still alive or nah
func (n *Node) checkPredecessor() bool {
	//log.Print("checking predecessor")
	n.mu.Lock()

	if n.Predecessor == nil || n.Predecessor.sameNode(n.SelfRef) {
		n.mu.Unlock()
		return false
	}

	predecessor := *n.Predecessor
	n.mu.Unlock()

	request := PingRequest{generateRandomToken(), n.SelfRef}
	reply := PingReply{Alive: false}

	err := call(
		predecessor,
		"Chord.Ping",
		&request,
		&reply,
	)
	if err == nil && reply.Token != request.Token {
		log.Print("Failed token check from ping request!")
	}

	if err != nil || !reply.Alive {
		n.mu.Lock()
		n.Predecessor = nil
		n.mu.Unlock()
		//log.Printf("Lost connection to predecessor: %s", predecessor.Address())
		return true
	}
	return false
}

// Simple RPC to notify a calling node if this node n is available
// NOTE: we do not need any mutexes here because it will always respond
// true unless this node is down
func (n *Node) Ping(req *PingRequest, reply *PingReply) error {
	reply.Alive = true
	reply.Token = req.Token
	return nil
}

func (n *Node) repairReplicas() bool {
	n.mu.RLock()

	successors := append([]NodeRef(nil), n.Successors...)

	files := make([]StoreFileRequest, 0, len(n.FilesContent))

	for filename, contents := range n.FilesContent {
		fileID, exists := n.FilesNameHash[filename]
		if !exists || fileID == nil {
			continue
		}

		files = append(files, StoreFileRequest{
			Filename: filename,
			Hash:     fileID,
			Contents: append([]byte(nil), contents...),
		})
	}

	var predecessor *NodeRef
	if n.Predecessor != nil {
		pred := *n.Predecessor
		predecessor = &pred
	}

	self := n.SelfRef

	n.mu.RUnlock()

	// Keep only files for which this node is the owner.
	ownedFiles := files

	if predecessor != nil {
		ownedFiles = make([]StoreFileRequest, 0, len(files))

		for _, file := range files {
			fileID := file.Hash

			if between(fileID, predecessor.ID, self.ID, true) {
				ownedFiles = append(ownedFiles, file)
			}
		}
	}

	desiredReplicaCount := replicaCount

	allSuccessful := true

	for _, file := range ownedFiles {
		copies := 1

		for _, successor := range successors {
			if copies >= desiredReplicaCount {
				break
			}

			if successor.ID == nil || successor.sameNode(self) {
				continue
			}

			var reply StoreFileReply

			err := call(
				successor,
				"Chord.ReceiveFile",
				file,
				&reply,
			)

			if err != nil {
				allSuccessful = false
				continue
			}

			if !reply.Success {
				allSuccessful = false
				continue
			}

			copies++
		}

		if copies < desiredReplicaCount {
			allSuccessful = false
		}
	}

	return allSuccessful
}

package main

import "log"

type Empty struct{}
type Success struct {
	Success bool
}

type PingReply struct {
	Alive bool
}

type NotifyRequest struct {
	Node NodeRef
}

type NodeReply struct {
	Node NodeRef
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

// Verifies immediate successor, if that has a better predecessor than that will be n's new immadiate successor
func (n *Node) stabilize() bool {
	n.mu.Lock()

	if len(n.Successors) == 0 {
		n.mu.Unlock()
		return false
	}

	successor := n.Successors[0]

	var reply NodeReply

	if successor.sameNode(n.SelfRef) {
		if n.Predecessor != nil {
			reply.Node = *n.Predecessor
		} else {
			n.mu.Unlock()
			return false
		}
	} else {
		n.mu.Unlock()
		if err := call(
			successor,
			"Chord.GetPredecessor",
			Empty{},
			&reply,
		); err != nil {
			return false
		}
		n.mu.Lock()
	}

	candidate := reply.Node

	if candidate.ID != nil && !candidate.sameNode(n.SelfRef) &&
		between(candidate.ID, n.SelfRef.ID, successor.ID, false) {

		n.Successors[0] = candidate
		successor = candidate
	}

	// we must unlock here so there is no deadlock between nodes trying to contact each other
	n.mu.Unlock()

	if successor.sameNode(n.SelfRef) {
		return true
	}

	var success Success

	if err := call(
		successor,
		"Chord.Notify",
		NotifyRequest{Node: n.SelfRef},
		&success,
	); err != nil {
		log.Print(err)
	}

	return success.Success
}

// Updates predecessor if the candidate is more correct than current
func (n *Node) Notify(req NotifyRequest, reply *Success) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	candidate := req.Node
	reply.Success = false

	if n.Predecessor == nil {
		pred := candidate
		n.Predecessor = &pred
		//log.Printf("Set predecessor to: %s", pred.Address())
		reply.Success = true
		return nil
	} else if n.Predecessor.sameNode(candidate) {
		reply.Success = true
		return nil
	}

	if between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		pred := candidate
		n.Predecessor = &pred
		//log.Printf("Set predecessor to: %s", pred.Address())
		reply.Success = true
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
	n.mu.Lock()

	if n.Predecessor == nil || n.Predecessor.sameNode(n.SelfRef) {
		n.mu.Unlock()
		return false
	}

	predecessor := *n.Predecessor
	n.mu.Unlock()

	reply := PingReply{Alive: false}

	err := call(
		predecessor,
		"Chord.Ping",
		Empty{},
		&reply,
	)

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
func (n *Node) Ping(req Empty, reply *PingReply) error {
	reply.Alive = true
	return nil
}

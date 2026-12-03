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
	defer n.mu.Unlock()

	if len(n.Successors) == 0 {
		return false
	}

	successor := n.Successors[0]

	var reply NodeReply

	if successor.sameNode(n.SelfRef) {
		if n.Predecessor != nil {
			reply.Node = *n.Predecessor
		} else {
			return false
		}
	} else {
		if err := call(
			successor,
			"Chord.GetPredecessor",
			Empty{},
			&reply,
		); err != nil {
			return false
		}
	}

	candidate := reply.Node

	if candidate.ID != nil && !candidate.sameNode(n.SelfRef) &&
		between(candidate.ID, n.SelfRef.ID, successor.ID, false) {

		n.Successors[0] = candidate
		successor = candidate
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
		log.Printf("Set predecessor to: %s", pred.Address())
		reply.Success = true
		return nil
	}

	if between(candidate.ID, n.Predecessor.ID, n.SelfRef.ID, false) {
		pred := candidate
		n.Predecessor = &pred
		log.Printf("Set predecessor to: %s", pred.Address())
		reply.Success = true
	}

	return nil
}

// Increments the fixing finger and finds that key's successor
func (n *Node) fixFingers() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.NextFinger++

	if n.NextFinger > FingerTableSize {
		n.NextFinger = 1
	}

	targetID := jump(n.SelfRef.ID, n.NextFinger)

	successor, err := n.find(targetID, n.SelfRef)
	if err != nil {
		//log.Println("Could not fix finger:", err)
		return false
	}

	n.FingerTable[n.NextFinger] = successor
	return false
}

// Pings predecessor whether its still alive or nah
func (n *Node) checkPredecessor() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Predecessor == nil || n.Predecessor.sameNode(n.SelfRef) {
		return false
	}

	predecessor := *n.Predecessor

	reply := PingReply{Alive: false}

	if predecessor.sameNode(n.SelfRef) {
		return false
	}

	err := call(
		predecessor,
		"Chord.Ping",
		Empty{},
		&reply,
	)

	if err != nil || !reply.Alive {
		n.Predecessor = nil
		log.Printf("Lost connection to predecessor: %s", predecessor.Address())
		return true
	}
	return false
}

// Simple RPC to notify a calling node if this node n is available
func (n *Node) Ping(req Empty, reply *PingReply) error {
	reply.Alive = true
	return nil
}

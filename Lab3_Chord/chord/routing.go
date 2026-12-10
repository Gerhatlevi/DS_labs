package main

import (
	"crypto/sha1"
	"fmt"
	"math/big"
)

type FindSuccessorRequest struct {
	ID     *big.Int
	Sender NodeRef
}

type FindSuccessorReply struct {
	Found bool
	Node  NodeRef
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
	comparison := start.Cmp(end)

	if comparison == 0 {
		if inclusive {
			return true
		}
		return value.Cmp(start) != 0
	}

	if comparison < 0 {
		return start.Cmp(value) < 0 &&
			(value.Cmp(end) < 0 ||
				(inclusive && value.Cmp(end) == 0))
	}

	return start.Cmp(value) < 0 ||
		value.Cmp(end) < 0 ||
		(inclusive && value.Cmp(end) == 0)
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

func (n *Node) FindSuccessor(req FindSuccessorRequest, reply *FindSuccessorReply) error {
	if n.IsKademlia && req.Sender.ID != nil {
		n.addToBucket(req.Sender)
	}

	if n.IsKademlia {
		next, err := n.kademliaLookup(req.ID)
		reply.Node = next
		reply.Found = true
		if err != nil {
			reply.Found = false
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	found, next := n.findSuccessor(req.ID)

	reply.Found = found
	reply.Node = next

	return nil
}

// closestPrecedingNode returns the closest known node
// that precedes id on the Chord ring. This is dependent on
// if we are running in base Chord mode or as Kademlia.
// If running with base Chord, then we lookup the next node
// based on the finger table. If running with Kademlia, we
// use the XOR heuristic and do a final linear sweep.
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
// NOTE: find is thread safe and will lock the existing n.mu mutex
func (n *Node) find(id *big.Int, start NodeRef) (NodeRef, error, int) {
	current := start

	const maxSteps = 256

	for i := 0; i < maxSteps; i++ {
		var reply FindSuccessorReply

		request := FindSuccessorRequest{
			ID:     id,
			Sender: n.SelfRef,
		}

		// if we are starting at this node, just look it up ourselves
		if current.sameNode(n.SelfRef) {
			n.mu.Lock()
			found, next := n.findSuccessor(id)
			n.mu.Unlock()

			reply.Found = found
			reply.Node = next
		} else {
			err := call(
				current,
				"Chord.FindSuccessor",
				request,
				&reply,
			)
			if err != nil {
				return NodeRef{}, fmt.Errorf(
					"lookup failed contacting %s: %w",
					current.IpAddr,
					err,
				), i
			}
		}

		if reply.Found {
			return reply.Node, nil, i + 1
		}

		nextNode := reply.Node

		if nextNode.ID == nil {
			return NodeRef{}, fmt.Errorf(
				"node %s returned an invalid referral",
				current.Address(),
			), i
		}

		current = nextNode
	}

	return NodeRef{}, fmt.Errorf(
		"lookup failed: exceeded maximum of %d steps",
		maxSteps,
	), maxSteps
}

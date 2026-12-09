package main

import (
	"fmt"
	"log"
	"math/big"
	"math/rand/v2"
)

// https://www.youtube.com/watch?v=1QdKhNpsj8M
// This guy made like 5 mistakes btw and he seems like a person you wanna punch in the face and also a bit misleading but easy to understand explanation xd

const (
	IDBits = 160
	K      = 20
	alpha  = 3
)

type FindNodeRequest struct {
	TargetID *big.Int
	Sender   NodeRef
}

type FindNodeReply struct {
	Closest NodeRef
}

// function implementation of creating a random token to be used to validate ping responses
func generateRandomToken() string {
	return hashString(string(rand.IntN(2 ^ 160))).String()
}

func (node *Node) AssertIsKademlia() {
	if !node.IsKademlia {
		log.Fatal("Attempted calling a Kademlia function when Node is not in Kademlia mode")
	}
}

func (node *Node) bucketIndex(otherID *big.Int) int {
	distance := new(big.Int).Xor(node.SelfRef.ID, otherID)

	if distance.Sign() == 0 {
		return -1
	}

	return distance.BitLen() - 1
}

// Used for getting the node that belongs to this ID or is the closest
// based on the Kademlia XOR heuristic function
func (n *Node) LookupNodeInBucket(id *big.Int) NodeRef {
	n.AssertIsKademlia()

	index := n.bucketIndex(id)

	n.mu.Lock()
	defer n.mu.Unlock()
	return n.KBuckets[index][0]
}

func (n *Node) ping(contact NodeRef) bool {
	request := PingRequest{generateRandomToken(), n.SelfRef}
	var reply PingReply

	err := call(
		contact,
		"Chord.Ping",
		request,
		&reply,
	)
	if reply.Token != request.Token {
		log.Print("Failed token check from ping request!")
	}

	return err == nil && reply.Alive && reply.Token == request.Token
}

func (n *Node) addToBucket(contact NodeRef) bool {
	if contact.ID == nil {
		return false
	}

	contact.ID = new(big.Int).Set(contact.ID)

	n.mu.Lock()

	if n.SelfRef.ID == nil ||
		n.SelfRef.ID.Cmp(contact.ID) == 0 {
		n.mu.Unlock()
		return false
	}

	index := n.bucketIndex(contact.ID)
	if index < 0 || index >= IDBits {
		n.mu.Unlock()
		return false
	}

	bucket := n.KBuckets[index]

	for i, existing := range bucket {
		if existing.ID != nil && existing.ID.Cmp(contact.ID) == 0 {
			copy(bucket[i:], bucket[i+1:])
			bucket[len(bucket)-1] = contact
			n.KBuckets[index] = bucket

			n.mu.Unlock()
			return false
		}
	}

	if len(bucket) < K {
		n.KBuckets[index] = append(bucket, contact)
		n.mu.Unlock()
		return true
	}

	oldest := bucket[0]
	oldestID := new(big.Int).Set(oldest.ID)

	n.mu.Unlock()

	alive := n.ping(oldest)

	n.mu.Lock()
	defer n.mu.Unlock()

	bucket = n.KBuckets[index]

	for _, existing := range bucket {
		if existing.ID != nil && existing.ID.Cmp(contact.ID) == 0 {
			return false
		}
	}

	oldestIndex := -1
	for i, existing := range bucket {
		if existing.ID != nil && existing.ID.Cmp(oldestID) == 0 {
			oldestIndex = i
			break
		}
	}

	if alive {
		if oldestIndex >= 0 {
			copy(bucket[oldestIndex:], bucket[oldestIndex+1:])
			bucket[len(bucket)-1] = oldest
			n.KBuckets[index] = bucket
		}
		return false
	}

	if oldestIndex > 0 {
		return false
	}

	if oldestIndex == 0 {
		bucket = append(bucket[:0], bucket[1:]...)
	}

	if len(bucket) < K {
		n.KBuckets[index] = append(bucket, contact)
		return true
	}

	return false
}

func (n *Node) findClosestNode(targetID *big.Int) NodeRef {
	n.AssertIsKademlia()

	if targetID == nil {
		return NodeRef{}
	}

	n.mu.RLock()
	defer n.mu.RUnlock()

	var closest NodeRef
	var closestDistance *big.Int

	for _, bucket := range n.KBuckets {
		for _, contact := range bucket {
			if contact.ID == nil || contact.sameNode(n.SelfRef) {
				continue
			}

			distance := new(big.Int).Xor(
				contact.ID,
				targetID,
			)

			if closestDistance == nil ||
				distance.Cmp(closestDistance) < 0 {

				closest = contact
				closestDistance = distance
			}
		}
	}

	return closest
}

func (n *Node) FindNode(req FindNodeRequest, reply *FindNodeReply) error {
	n.AssertIsKademlia()

	if req.TargetID == nil {
		return fmt.Errorf("FindNode: target ID is nil")
	}

	if req.Sender.ID != nil {
		n.addToBucket(req.Sender)
	}

	closest := n.findClosestNode(req.TargetID)

	selfDistance := new(big.Int).Xor(
		n.SelfRef.ID,
		req.TargetID,
	)

	if closest.ID == nil {
		closest = n.SelfRef
	} else {
		contactDistance := new(big.Int).Xor(
			closest.ID,
			req.TargetID,
		)

		if selfDistance.Cmp(contactDistance) < 0 {
			closest = n.SelfRef
		}
	}

	reply.Closest = closest

	return nil
}

func (n *Node) askFindNode(contact NodeRef, targetID *big.Int) (NodeRef, error) {
	if contact.ID == nil {
		return NodeRef{}, fmt.Errorf("contact has no ID")
	}

	if targetID == nil {
		return NodeRef{}, fmt.Errorf("target ID is nil")
	}

	request := FindNodeRequest{
		TargetID: targetID,
		Sender:   n.SelfRef,
	}

	var reply FindNodeReply

	err := call(contact, "Chord.FindNode", request, &reply)
	if err != nil {
		return NodeRef{}, err
	}

	if reply.Closest.ID == nil {
		return NodeRef{}, fmt.Errorf("remote node returned an empty contact")
	}

	return reply.Closest, nil
}

func (n *Node) kademliaLookup(
	targetID *big.Int,
) (NodeRef, error) {
	n.AssertIsKademlia()

	if targetID == nil {
		return NodeRef{}, fmt.Errorf("target ID is nil")
	}

	current := n.findClosestNode(targetID)

	if current.ID == nil {
		current = n.SelfRef
	}

	visited := make(map[string]bool)

	for {
		visited[current.ID.String()] = true

		next, err := n.askFindNode(current, targetID)
		if err != nil {
			return current, fmt.Errorf(
				"failed to query node %s: %w",
				current.ID.String(),
				err,
			)
		}

		currentDistance := new(big.Int).Xor(
			current.ID,
			targetID,
		)

		nextDistance := new(big.Int).Xor(
			next.ID,
			targetID,
		)

		if nextDistance.Cmp(currentDistance) >= 0 {
			return current, nil
		}

		if visited[next.ID.String()] {
			return current, nil
		}

		n.addToBucket(next)

		current = next
	}
}

func (n *Node) linearSweep(startNode NodeRef, filename string) (NodeRef, []byte, error) {
	current := startNode
	visited := make(map[string]bool)

	for {
		if current.ID == nil {
			return NodeRef{}, nil, fmt.Errorf("invalid node reference")
		}

		id := current.ID.String()
		if visited[id] {
			return NodeRef{}, nil, fmt.Errorf(
				"file %s not found after traversing the ring",
			)
		}
		visited[id] = true

		contents, found, err := n.tryGetFile(current, filename)
		if err != nil {
			return NodeRef{}, nil, err
		}
		if found {
			return current, contents, nil
		}

		var reply SuccessorListReply
		err = call(current, "Chord.GetSuccessorList", Empty{}, &reply)
		if err != nil {
			return NodeRef{}, nil, err
		}

		if len(reply.Successors) == 0 {
			return NodeRef{}, nil, fmt.Errorf("node has no successors")
		}

		var last NodeRef

		for _, successor := range reply.Successors {
			if successor.ID == nil || visited[successor.ID.String()] {
				continue
			}

			visited[successor.ID.String()] = true

			contents, found, err := n.tryGetFile(successor, filename)
			if err != nil {
				return NodeRef{}, nil, err
			}
			if found {
				return successor, contents, nil
			}

			last = successor
		}

		if last.ID == nil {
			return NodeRef{}, nil, fmt.Errorf(
				"file %s not found after traversing the ring",
				filename,
			)
		}

		current = last
	}
}

func (n *Node) KademliaLookup(fileName string) error {
	targetID := hashString(fileName)

	startNode, err := n.kademliaLookup(targetID)
	if err != nil {
		return fmt.Errorf("Kademlia lookup failed: %w", err)
	}

	owner, content, err := n.linearSweep(startNode, fileName)
	if err != nil {
		return fmt.Errorf("linear sweep failed: %w", err)
	}

	printFoundFile(owner, content)

	return nil
}

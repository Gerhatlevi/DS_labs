package main

import (
	"fmt"
	"log"
	"math/big"
	"math/rand/v2"
	"slices"
	"sync"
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
	KBucket []NodeRef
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

	bucket, ok := n.KBuckets[index]
	if !ok {
		bucket = []NodeRef{}
		if index > n.MaxBucket {
			n.MaxBucket = index
		}
	}

	for i, existing := range bucket {
		if existing.ID != nil && existing.ID.Cmp(contact.ID) == 0 {
			if len(bucket) > 1 {
				// move the value to the bottom of the list
				copy(bucket[i:], bucket[i+1:])
				bucket[len(bucket)-1] = contact
				n.KBuckets[index] = bucket
			}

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

func (n *Node) findClosestNodes(targetID *big.Int) []NodeRef {
	n.AssertIsKademlia()

	if targetID == nil {
		return []NodeRef{}
	}

	n.mu.RLock()
	defer n.mu.RUnlock()

	if len(n.KBuckets) == 0 {
		return []NodeRef{}
	}

	index := n.bucketIndex(targetID)

	seenList := make(map[NodeRef]struct{})
	bucketList := make([]NodeRef, 0, K)

	addBucket := func(bucketIndex int) bool {
		contacts, exists := n.KBuckets[bucketIndex]
		if !exists {
			return false
		}

		for _, contact := range contacts {
			// ensure we get back a unique list of nodes
			if _, ok := seenList[contact]; !ok {
				bucketList = append(bucketList, contact)
				seenList[contact] = struct{}{}
			}

			if len(bucketList) == K {
				return true
			}
		}

		return false
	}

	if addBucket(index) {
		return bucketList
	}

	for distance := 1; distance < IDBits; distance++ {
		lower := index - distance
		upper := index + distance

		if lower >= 0 {
			if addBucket(lower) {
				return bucketList
			}
		}

		if upper < IDBits-1 {
			if addBucket(upper) {
				return bucketList
			}
		}

		if lower < 0 && upper > IDBits-1 {
			break
		}
	}

	// Last resort the other side of the tree
	addBucket(IDBits - 1)

	return bucketList
}

func (n *Node) FindNode(req FindNodeRequest, reply *FindNodeReply) error {
	n.AssertIsKademlia()

	if req.TargetID == nil {
		return fmt.Errorf("FindNode: target ID is nil")
	}

	if req.Sender.ID != nil {
		n.addToBucket(req.Sender)
	}

	closestNodes := n.findClosestNodes(req.TargetID)

	reply.KBucket = closestNodes

	return nil
}

func (n *Node) askFindNode(contact NodeRef, targetID *big.Int) ([]NodeRef, error) {
	if contact.ID == nil {
		return []NodeRef{}, fmt.Errorf("contact has no ID")
	}

	if targetID == nil {
		return []NodeRef{}, fmt.Errorf("target ID is nil")
	}

	request := FindNodeRequest{
		TargetID: targetID,
		Sender:   n.SelfRef,
	}

	var reply FindNodeReply

	err := call(contact, "Chord.FindNode", request, &reply)
	if err != nil {
		return []NodeRef{}, err
	}

	return reply.KBucket, nil
}

func (n *Node) kademliaLookup(
	targetID *big.Int,
) (NodeRef, error) {
	n.AssertIsKademlia()

	if targetID == nil {
		return NodeRef{}, fmt.Errorf("target ID is nil")
	}

	currentNodes := n.findClosestNodes(targetID)
	if len(currentNodes) == 0 {
		return n.SelfRef, nil
	}

	closestNode := currentNodes[0]
	closestDistance := new(big.Int).Xor(
		closestNode.ID,
		targetID,
	)

	visited := make(map[string]struct{})

	numIterations := 0
	for {
		if len(currentNodes) == 0 {
			thisDistance := new(big.Int).Xor(
				n.SelfRef.ID,
				targetID,
			)

			// check if this node was actually closer than the one we heard back
			if thisDistance.Cmp(closestDistance) < 0 {
				return n.SelfRef, nil
			}

			if SHOW_METRICS {
				log.Printf("Kademlia lookup took %d iterations\n", numIterations)
			}
			return closestNode, nil
		}

		numIterations += 1

		var wg sync.WaitGroup
		newNodes := make(map[NodeRef]struct{})
		newNodeMu := sync.Mutex{}
		numCreatedThreads := 0

		// kick off alpha number of lookups concurrently
		for i := range alpha {
			if len(currentNodes) > i {
				nextNode := currentNodes[i]
				// skip if we already visited this node
				if _, ok := visited[nextNode.ID.String()]; ok {
					continue
				}
				visited[nextNode.ID.String()] = struct{}{}
				numCreatedThreads += 1

				// add another go routine to wait for
				wg.Add(1)
				go func() {
					nextNodes, _ := n.askFindNode(currentNodes[i], targetID)
					newNodeMu.Lock()
					for _, node := range nextNodes {
						newNodes[node] = struct{}{}
					}
					newNodeMu.Unlock()
					wg.Done()
				}()
			}
		}

		// wait on the requests we made
		wg.Wait()

		// remove the nodes we just kicked off from our check list
		currentNodes = slices.Delete(currentNodes, 0, numCreatedThreads)

		// check the responses we got back from this round of lookups
		for node := range newNodes {
			nextDistance := new(big.Int).Xor(
				node.ID,
				targetID,
			)

			// ignore this node we heard back if we already visited it
			if _, ok := visited[node.ID.String()]; ok {
				continue
			}

			// only add this node to the list to check if it contains a closer node
			if nextDistance.Cmp(closestDistance) < 0 {
				closestDistance = nextDistance
				closestNode = node

				currentNodes = append(currentNodes, node)
			}
		}
	}
}

func (n *Node) linearSweep(startNode NodeRef, filename string) (NodeRef, []byte, error) {
	current := startNode
	visited := make(map[string]bool)

	numIterations := 0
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
		/*if err != nil {
		return NodeRef{}, nil, err
		}*/
		if found {
			if SHOW_METRICS {
				log.Printf("Kademlia linear sweep required %d iterations\n", numIterations)
			}
			return current, contents, nil
		}

		numIterations += 1

		var reply SuccessorListReply
		err = call(current, "Chord.GetSuccessorList", Empty{}, &reply)
		if err != nil {
			// if we failed to get the file, substitute with our successor list
			n.mu.RLock()
			reply.Successors = n.Successors
			n.mu.RUnlock()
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

			contents, found, _ := n.tryGetFile(successor, filename)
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

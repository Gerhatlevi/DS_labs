package main

import (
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
	request := PingRequest{generateRandomToken()}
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

	return err == nil && reply.Alive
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

func (n *Node) removeFromBucket(contactID *big.Int) bool {
	if contactID == nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.SelfRef.ID == nil {
		return false
	}

	index := n.bucketIndex(contactID)
	if index < 0 || index >= IDBits {
		return false
	}

	bucket := n.KBuckets[index]

	for i, contact := range bucket {
		if contact.ID != nil && contact.ID.Cmp(contactID) == 0 {
			n.KBuckets[index] = append(
				bucket[:i],
				bucket[i+1:]...,
			)
			return true
		}
	}

	return false
}

func (n *Node) getBucketContacts(index int) []NodeRef {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if index < 0 || index >= IDBits {
		return nil
	}

	bucket := n.KBuckets[index]
	contacts := make([]NodeRef, len(bucket))
	copy(contacts, bucket)

	for i := range contacts {
		if contacts[i].ID != nil {
			contacts[i].ID = new(big.Int).Set(contacts[i].ID)
		}
	}

	return contacts
}

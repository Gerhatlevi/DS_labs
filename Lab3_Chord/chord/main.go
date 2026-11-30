package main

import (
	"crypto/sha1"
	"flag"
	"fmt"
	"log"
	"math/big"
)

const SuccessorsSaved = 20  // idk how many should we save
const FingerTableSize = 160 //number of bits in hash

// Information needed to indentify and contact a Chord node
type NodeRef struct {
	IpAddr string
	IpPort int
	ID     *big.Int
}

type Node struct {
	SelfRef     NodeRef
	Successors  []NodeRef
	Predecessor *NodeRef
	FingerTable []NodeRef

	Files map[string]string
}

type FindSuccessorRequest struct {
	ID *big.Int
}

type FindSuccessorReply struct {
	Found bool
	Node  NodeRef
}

func call(IpAddr string, IpPort int, method string, request interface{}, reply interface{}) error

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

		// Ask the current node to find the successor or
		// suggest a better node to continue the search.
		err := call(
			current.IpAddr,
			current.IpPort,
			"FindSuccessor",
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

		// If the current node found the owner, return it.
		if reply.Found {
			return reply.Node, nil
		}

		// Otherwise, continue searching from the suggested node.
		nextNode := reply.Node

		if nextNode.ID == nil {
			return NodeRef{}, fmt.Errorf(
				"node %s returned an invalid referral",
				current.IpAddr,
			)
		}

		// Prevent getting stuck contacting the same node.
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

func (n *Node) FindSuccessor(
	req FindSuccessorRequest,
	reply *FindSuccessorReply,
) error {
	found, next := n.findSuccessor(req.ID)

	reply.Found = found
	reply.Node = next

	return nil
}

func hashString(input string) *big.Int {
	hasher := sha1.New()
	hasher.Write([]byte(input))
	return new(big.Int).SetBytes(hasher.Sum(nil))
}

const m = 160 // Keysize in bits, from the paper's notation
var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(m), nil)

func jump(id *big.Int, fingerEntry int) *big.Int {
	fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
	jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
	sum := new(big.Int).Add(id, jump)

	return new(big.Int).Mod(sum, hashMod)
}

func between(value, start, end *big.Int, inclusive bool) bool {
	if end.Cmp(start) > 0 {
		return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
	} else {
		return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
	}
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

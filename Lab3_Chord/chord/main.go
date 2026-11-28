package main

import (
	"crypto/sha1"
	"flag"
	"fmt"
	"log"
)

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

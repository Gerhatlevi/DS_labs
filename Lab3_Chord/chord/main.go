package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"time"
)

const FingerTableSize = 160 //number of bits in hash,  Keysize in bits, from the paper's notation
var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(FingerTableSize), nil)

var SHOW_METRICS = false

// Networking Stuff, partly from previous lab
func call(node NodeRef, method string, request interface{}, reply interface{}) error {
	client, err := rpc.DialHTTP("tcp", node.Address())
	if err != nil {
		return err
	}
	defer client.Close()

	return client.Call(method, request, reply)
}

func (n *Node) startServer() error {
	if err := rpc.RegisterName("Chord", n); err != nil {
		return err
	}

	rpc.HandleHTTP()
	address := net.JoinHostPort(
		n.SelfRef.IpAddr,
		fmt.Sprintf("%d", n.SelfRef.IpPort),
	)

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}

	return http.Serve(listener, nil)
}

func startStabilizationRoutine(duration int64, function func() bool, node *Node) {
	go func(lastTimeStamp time.Time, duration int64) {
		for {
			if time.Since(lastTimeStamp).Milliseconds() > duration {
				if ok := function(); ok {
					//node.PrintState()
				}
				lastTimeStamp = time.Now()
			}
		}
	}(time.Now(), duration)
}

func getUserInput() (string, []string) {
	fmt.Print("> ")
	reader := bufio.NewReader(os.Stdin)
	userInput, err := reader.ReadString('\n')

	// used for handling EOF for ctrl+d in terminal
	if err != nil {
		os.Exit(0)
	}

	userInput = strings.TrimSuffix(userInput, "\n")
	commandParts := strings.Split(userInput, " ")

	command := commandParts[0]

	return command, commandParts
}

// simple helper function to be used in visualizing the Chord ring
func (node *Node) dumpIDToFile() {
	// generate file names with the established node ids for debug purposes
	file, err := os.Create(fmt.Sprintf("node_id_%s", node.SelfRef.ID.Text(16)))
	if err != nil {
		log.Fatal(err)
	}
	file.Close()
}

func (node *Node) handleCommands() {
	for {
		command, commandParts := getUserInput()

		// handle the supported commands for this particular Chord node
		switch command {
		case "Lookup":
			fileName := commandParts[1]
			algorithm := "Chord"
			start := time.Now()
			var err error
			if node.IsKademlia {
				err = node.KademliaLookup(fileName)
				algorithm = "Kademlia"
			} else {
				err = node.Lookup(fileName)
			}
			if err != nil {
				log.Print(err)
			}
			duration := time.Since(start)
			log.Printf("%s lookup duration: %s", algorithm, duration)
		case "StoreFile":
			fileName := commandParts[1]
			//if err := node.StoreFile(fileName); err != nil {
			//	log.Print(err)
			//}
			if err := node.StoreFileRobust(fileName); err != nil {
				log.Print(err)
			}
		case "PrintState":
			node.PrintState()
		default:
			log.Print("Command not recognized")
		}
	}
}

// Helper function for the Node struct that handles spinning up the main node and starting all goroutines
// and rpc servers required for the Chord implementation to run
func (node *Node) handleNode(chordIp string, chordPort int, numSuccessors int, stabilizeMs int64, fixFingersMs int64, checkPredecessorMs int64) {
}

func main() {
	// handle the command line arguments for Chord
	var ipAddr = flag.String("a", "", "The IP address that the Chord client will bind to, as well as advertise to other nodes. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified.")
	var ipPort = flag.Int("p", 0, "The port that the Chord client will bind to and listen on. Represented as a base-10 integer. Must be specified.")
	var chordIp = flag.String("ja", "", "The IP address of the machine running a Chord node. The Chord client will join this node’s ring. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified if --jp is specified.")
	var chordPort = flag.Int("jp", 0, "The port that an existing Chord node is bound to and listening on. The Chord client will join this node’s ring. Represented as a base-10 integer. Must be specified if --ja is specified.")
	var stabilizeMs = flag.Int64("ts", 100, "The time in milliseconds between invocations of ‘stabilize’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var fixFingersMs = flag.Int64("tff", 100, "The time in milliseconds between invocations of ‘fix fingers’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var checkPredecessorMs = flag.Int64("tcp", 1000, "The time in milliseconds between invocations of ‘check predecessor’. Represented as a base-10 integer. Must be a value in the range of [1,60000].")
	var numSuccessors = flag.Int("r", 1, "The number of successors maintained by the Chord client. Represented as a base-10 integer. Must be a value in the range of [1,32].")
	var clientID = flag.String("i", "", "The identifier (ID) assigned to the Chord client which will override the ID computed by the SHA1 sum of the client’s IP address and port number. If not given, uses the hash of the concatenated ip and port '<ip>:<port>''.")
	var useKademlia = flag.Bool("k", false, "Specifies if Kademlia should be used for the routing instead of Chord")
	var visualize = flag.Bool("v", false, "Determines whether or not to dump the IDs to a file to be used for visualizing the Chord ring")
	var metrics = flag.Bool("m", false, "Determines whether or not to print the metrics for lookups")
	flag.Parse()

	SHOW_METRICS = *metrics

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

	// attempt to parse the user ID and default to the sha1 hash of the ip and port otherwise
	cID := big.NewInt(0)
	if *clientID == "" {
		addrString := fmt.Sprintf("%s:%d", *ipAddr, *ipPort)
		cID = hashString(addrString)
	} else {
		// attempt to parse the input as a big int and use as the ID override
		if userProvidedID, err := strconv.Atoi(*clientID); err == nil {
			cID = big.NewInt(int64(userProvidedID))
		} else {
			log.Fatal("Failed to parse provided ID override, should be an integer")
		}
	}

	node := Node{
		SelfRef: NodeRef{
			IpAddr: *ipAddr,
			IpPort: *ipPort,
			ID:     cID,
		},
	}

	if *useKademlia {
		node.IsKademlia = true
		node.KBuckets = make(map[int][]NodeRef)
		node.MaxBucket = -1
	}

	if *visualize {
		node.dumpIDToFile()
	}

	// connect to the existing chord ring
	if *chordIp != "" && *chordPort != 0 {
		bootstrapNode := NodeRef{
			IpAddr: *chordIp,
			IpPort: *chordPort,
		}
		if err := node.join(bootstrapNode, *numSuccessors); err != nil {
			log.Fatal(err)
		}
	} else {
		// create a new chord ring
		node.create(*numSuccessors)
	}

	// kick off a goroutine to handle stabilization
	startStabilizationRoutine(*stabilizeMs, node.stabilize, &node)
	startStabilizationRoutine(*checkPredecessorMs, node.checkPredecessor, &node)

	// only need to fix fingers if we are not using Kademlia
	if !node.IsKademlia {
		startStabilizationRoutine(*fixFingersMs, node.fixFingers, &node)
	}

	// start the server in a different go routine
	go func() {
		if err := node.startServer(); err != nil {
			log.Fatal("Failed to start server at provided port: %s", err)
		}
	}()

	// read commands from the user for this node
	node.handleCommands()
}

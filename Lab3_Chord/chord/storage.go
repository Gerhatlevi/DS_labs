package main

import (
	"fmt"
	"log"
	"math/big"
	"os"
	"path/filepath"
)

const replicaCount = 3

type StoreFileRequest struct {
	Filename string
	Hash     *big.Int
	Contents []byte
}

type StoreFileReply struct {
	Success bool
}

type GetFileRequest struct {
	Filename string
}

type GetFileReply struct {
	Found    bool
	Contents []byte
}

func (n *Node) receiveFile(file StoreFileRequest) {
	if n.FilesContent == nil {
		n.FilesContent = make(map[string][]byte)
	}
	if n.FilesNameHash == nil {
		n.FilesNameHash = make(map[string]*big.Int)
	}

	n.FilesContent[file.Filename] = append([]byte(nil), file.Contents...)

	if file.Hash != nil {
		n.FilesNameHash[file.Filename] = new(big.Int).Set(file.Hash)
	} else {
		n.FilesNameHash[file.Filename] = hashString(file.Filename)
	}
}

func (n *Node) ReceiveFile(req StoreFileRequest, reply *StoreFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.receiveFile(req)
	reply.Success = true

	return nil
}

// Stores a file on one node, either locally or through RPC.
func (n *Node) storeFileOnNode(target NodeRef, request StoreFileRequest) error {
	if target.sameNode(n.SelfRef) {
		n.mu.Lock()
		defer n.mu.Unlock()

		n.receiveFile(request)
		return nil
	}

	var reply StoreFileReply
	if err := call(
		target,
		"Chord.ReceiveFile",
		request,
		&reply,
	); err != nil {
		return err
	}

	if !reply.Success {
		return fmt.Errorf("node %s rejected the file", target.Address())
	}

	return nil
}

// Hashes the filename, finds its owner, and stores replicas.
func (n *Node) StoreFileRobust(path string) error {
	contents, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("could not read file: %w", err)
	}

	filename := filepath.Base(path)
	key := hashString(filename)

	owner, err, _ := n.find(key, n.SelfRef)
	if err != nil {
		return fmt.Errorf("could not find file owner: %w", err)
	}

	// Get the successor list from the owner.
	var successors []NodeRef

	if owner.sameNode(n.SelfRef) {
		n.mu.RLock()
		// still no idea how this ... work lol
		// Got it, it unpacks Successors cus it has to be NodeRed and not []NodeRef
		successors = append([]NodeRef(nil), n.Successors...)
		n.mu.RUnlock()
	} else {
		var reply SuccessorListReply

		if err := call(
			owner,
			"Chord.GetSuccessorList",
			Empty{},
			&reply,
		); err != nil {
			return fmt.Errorf("could not get owner's successor list: %w", err)
		}

		successors = reply.Successors
	}

	desiredCopies := replicaCount

	request := StoreFileRequest{
		Filename: filename,
		Hash:     key,
		Contents: contents,
	}

	if err := n.storeFileOnNode(owner, request); err != nil {
		return fmt.Errorf("could not store file on owner: %w", err)
	}

	storedNodes := []NodeRef{owner}

	for _, successor := range successors {
		if len(storedNodes) >= desiredCopies {
			break
		}

		alreadyStored := false
		for _, stored := range storedNodes {
			if stored.sameNode(successor) {
				alreadyStored = true
				break
			}
		}

		if alreadyStored {
			continue
		}

		if err := n.storeFileOnNode(successor, request); err != nil {
			continue
		}

		storedNodes = append(storedNodes, successor)
	}

	return nil
}

func (n *Node) getFile(filename string) ([]byte, bool) {
	contents, exists := n.FilesContent[filename]
	return contents, exists
}

func (n *Node) GetFile(req GetFileRequest, reply *GetFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	contents, exists := n.getFile(req.Filename)

	reply.Found = exists
	reply.Contents = contents

	return nil
}

// tryGetFile tries to retrieve a file from a specific node.
// It returns the contents, whether the file was found, and any RPC error.
func (n *Node) tryGetFile(
	target NodeRef,
	filename string,
) ([]byte, bool, error) {
	if target.ID == nil {
		return nil, false, fmt.Errorf("invalid node reference")
	}

	var reply GetFileReply

	if target.sameNode(n.SelfRef) {
		n.mu.RLock()
		contents, exists := n.getFile(filename)
		n.mu.RUnlock()

		return contents, exists, nil
	}
	err := call(
		target,
		"Chord.GetFile",
		GetFileRequest{Filename: filename},
		&reply,
	)
	if err != nil {
		return nil, false, err
	}

	return reply.Contents, reply.Found, nil
}

func printFoundFile(target NodeRef, contents []byte) {
	fmt.Printf("Found on ID: %s\n", target.ID.Text(16))
	fmt.Printf("Found on Address: %s\n", target.Address())
	fmt.Printf("File Contents:\n%s\n", contents)
}

// containsNode checks whether a node is already in a list.
func containsNode(nodes []NodeRef, candidate NodeRef) bool {
	for _, node := range nodes {
		if node.sameNode(candidate) {
			return true
		}
	}
	return false
}

func (n *Node) Lookup(filename string) error {
	key := hashString(filename)

	n.mu.RLock()
	selfRef := n.SelfRef
	localSuccessors := append([]NodeRef(nil), n.Successors...)
	n.mu.RUnlock()

	tried := make([]NodeRef, 0)

	// 1. Find and try the original owner.
	owner, findErr, iterations := n.find(key, selfRef)

	if findErr == nil && owner.ID != nil {
		contents, found, err := n.tryGetFile(owner, filename)
		tried = appendUniqueNode(tried, owner)

		if err == nil && found {
			if SHOW_METRICS {
				log.Printf("Chord lookup took %d iterations", iterations)
			}
			printFoundFile(owner, contents)
			return nil
		}

		// 2. If the owner is in our local successor list,
		// try the successors after it.
		ownerIdx := -1

		for i, succ := range localSuccessors {
			if succ.ID != nil && succ.sameNode(owner) {
				ownerIdx = i
				break
			}
		}

		if ownerIdx != -1 {
			for i := ownerIdx + 1; i < len(localSuccessors); i++ {
				candidate := localSuccessors[i]

				if containsNode(tried, candidate) {
					continue
				}

				contents, found, err := n.tryGetFile(candidate, filename)
				tried = appendUniqueNode(tried, candidate)
				iterations += 1

				if err == nil && found {
					if SHOW_METRICS {
						log.Printf("Chord lookup took %d iterations", iterations)
					}
					printFoundFile(candidate, contents)
					return nil
				}
			}
		}
	}

	// 3. Use a nearby node to discover more possible replicas.
	// This also runs if the initial find() failed.
	if owner.ID != nil {
		predecessor := n.closestPrecedingNode(owner.ID)

		if predecessor.ID != nil && !containsNode(tried, predecessor) {
			var successorReply SuccessorListReply

			err := call(
				predecessor,
				"Chord.GetSuccessorList",
				Empty{},
				&successorReply,
			)

			if err == nil {
				for _, candidate := range successorReply.Successors {
					if containsNode(tried, candidate) {
						continue
					}

					contents, found, err := n.tryGetFile(candidate, filename)
					tried = appendUniqueNode(tried, candidate)
					iterations += 1

					if err == nil && found {
						if SHOW_METRICS {
							log.Printf("Chord lookup took %d iterations", iterations)
						}
						printFoundFile(candidate, contents)
						return nil
					}
				}
			}
		}
	}

	// 4. If the original lookup failed, try our local successors
	for _, candidate := range localSuccessors {
		if candidate.ID == nil || containsNode(tried, candidate) {
			continue
		}

		contents, found, err := n.tryGetFile(candidate, filename)
		tried = appendUniqueNode(tried, candidate)
		iterations += 1

		if err == nil && found {
			if SHOW_METRICS {
				log.Printf("Chord lookup took %d iterations", iterations)
			}
			printFoundFile(candidate, contents)
			return nil
		}
	}

	return fmt.Errorf(
		"file %q was not found on its owner or any reachable replica",
		filename,
	)
}

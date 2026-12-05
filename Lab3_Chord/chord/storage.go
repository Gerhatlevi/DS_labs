package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
)

type StoreFileRequest struct {
	Filename string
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

func (n *Node) receiveFile(req StoreFileRequest) {
	if n.Files == nil {
		n.Files = make(map[string][]byte)
	}

	n.Files[req.Filename] = req.Contents
}

// Stores file on given node
func (n *Node) ReceiveFile(req StoreFileRequest, reply *StoreFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.receiveFile(req)
	reply.Success = true

	return nil
}

// hash file, locates it and stores it
func (n *Node) StoreFile(path string) error {
	contents, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("could not read file: %w", err)
	}

	filename := filepath.Base(path)

	key := hashString(filename)

	// n.find is thread safe
	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return err
	}

	request := StoreFileRequest{
		Filename: filename,
		Contents: contents,
	}

	var reply StoreFileReply

	if owner.sameNode(n.SelfRef) {
		n.mu.Lock()
		n.receiveFile(request)
		n.mu.Unlock()
		reply.Success = true
	} else {
		err = call(
			owner,
			"Chord.ReceiveFile",
			request,
			&reply,
		)
	}

	if err != nil {
		return fmt.Errorf("could not upload file: %w", err)
	}

	if !reply.Success {
		return fmt.Errorf("file upload failed")
	}

	fmt.Printf("Stored %s at %s:%d\n",
		filename, owner.IpAddr, owner.IpPort)

	return nil
}

// Stores a file on one node, either locally or through RPC.
func (n *Node) storeFileOnNode(
	target NodeRef,
	request StoreFileRequest,
) error {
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

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return fmt.Errorf("could not find file owner: %w", err)
	}

	// Get the successor list from the owner.
	var successors []NodeRef

	if owner.sameNode(n.SelfRef) {
		n.mu.RLock()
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

	desiredCopies := (len(successors) + 1) / 2
	if desiredCopies < 2 {
		desiredCopies = 2
	}

	request := StoreFileRequest{
		Filename: filename,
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
	contents, exists := n.Files[filename]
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

// hash filename, finds it and gets its content
func (n *Node) Lookup(filename string) error {
	key := hashString(filename)

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return fmt.Errorf("could not find file owner: %w", err)
	}

	var successors []NodeRef

	if owner.sameNode(n.SelfRef) {
		n.mu.RLock()
		successors = append([]NodeRef(nil), n.Successors...)
		n.mu.RUnlock()
	} else {
		var listReply SuccessorListReply

		if err := call(
			owner,
			"Chord.GetSuccessorList",
			Empty{},
			&listReply,
		); err != nil {
			return fmt.Errorf("could not get successor list: %w", err)
		}

		successors = listReply.Successors
	}

	targets := []NodeRef{owner}

	for _, successor := range successors {
		duplicate := false

		for _, target := range targets {
			if target.sameNode(successor) {
				duplicate = true
				break
			}
		}

		if !duplicate {
			targets = append(targets, successor)
		}
	}

	for _, target := range targets {
		var reply GetFileReply

		if target.sameNode(n.SelfRef) {
			n.mu.RLock()
			contents, exists := n.getFile(filename)
			reply.Found = exists
			reply.Contents = contents
			n.mu.RUnlock()
		} else {
			err := call(
				target,
				"Chord.GetFile",
				GetFileRequest{Filename: filename},
				&reply,
			)

			if err != nil {
				log.Printf(
					"Could not contact %s: %v",
					target.Address(),
					err,
				)
				continue
			}
		}

		if reply.Found {
			return nil
		}
	}

	return fmt.Errorf(
		"file %q was not found on owner or its successors",
		filename,
	)
}

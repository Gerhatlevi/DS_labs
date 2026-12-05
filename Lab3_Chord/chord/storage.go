package main

import (
	"fmt"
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
		return err
	}

	var reply GetFileReply

	n.mu.Lock()
	// don't want to call RPC if on same node due to locks
	if owner.sameNode(n.SelfRef) {
		contents, exists := n.getFile(filename)

		reply.Found = exists
		reply.Contents = contents
		n.mu.Unlock()
	} else {
		n.mu.Unlock()
		err = call(
			owner,
			"Chord.GetFile",
			GetFileRequest{Filename: filename},
			&reply,
		)
	}

	if err != nil {
		return fmt.Errorf("could not retrieve file: %w", err)
	}

	if !reply.Found {
		return fmt.Errorf("file %q was not found", filename)
	}

	fmt.Printf("Owner ID: %s\n", owner.ID.Text(16))
	fmt.Printf("Owner Address: %s\n", owner.Address())
	fmt.Printf("File Contents:\n%s\n", reply.Contents)

	return nil
}

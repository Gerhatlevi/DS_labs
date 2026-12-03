package main

import (
	"fmt"
	"os"
	"path/filepath"
)

type StoreFileRequest struct {
	Filename string
	Contents string
}

type StoreFileReply struct {
	Success bool
}

type GetFileRequest struct {
	Filename string
}

type GetFileReply struct {
	Found    bool
	Contents string
}

// Stores file on given node
func (n *Node) ReceiveFile(req StoreFileRequest, reply *StoreFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.Files == nil {
		n.Files = make(map[string]string)
	}

	n.Files[req.Filename] = req.Contents
	reply.Success = true

	return nil
}

// hash file, locates it and stores it
func (n *Node) StoreFile(path string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	contents, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("could not read file: %w", err)
	}

	filename := filepath.Base(path)

	key := hashString(filename)

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return err
	}

	request := StoreFileRequest{
		Filename: filename,
		Contents: string(contents),
	}

	var reply StoreFileReply

	err = call(
		owner,
		"Chord.ReceiveFile",
		request,
		&reply,
	)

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

func (n *Node) GetFile(req GetFileRequest, reply *GetFileReply) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	contents, exists := n.Files[req.Filename]

	reply.Found = exists
	reply.Contents = contents

	return nil
}

// hash filename, finds it and gets its content
func (n *Node) Lookup(filename string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	key := hashString(filename)

	owner, err := n.find(key, n.SelfRef)
	if err != nil {
		return err
	}

	var reply GetFileReply

	err = call(
		owner,
		"Chord.GetFile",
		GetFileRequest{Filename: filename},
		&reply,
	)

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

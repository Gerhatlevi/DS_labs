package mr

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const DEFAULT_WORKER_RPC_PORT = "5555"
const DEFAULT_COORDINATOR_ADDRESS = "localhost:1234"

type WorkerState struct {
	mu                 sync.Mutex
	mapIDs             []int
	servePort          int
	coordinatorAddress string
	registered         bool
	uuid               string
	straggleRate       int
	jobDone            bool
}

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// Used for getting the current outbound ip address that can be used for
// taken from https://stackoverflow.com/questions/23558425/how-do-i-get-the-local-ip-address-in-go
func getIP() string {
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	localAddr := conn.LocalAddr().(*net.UDPAddr)

	return localAddr.IP.String()
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// Helper function to facilitate fully reading a file from disk. Used primarily
// for sending intermediate data to other workers that require reduce job data.
func readFile(fileName string) ([]byte, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return []byte{}, err
	}
	content, err := io.ReadAll(file)
	file.Close()
	if err != nil {
		return []byte{}, err
	}

	return content, err
}

// straggle is a helper function to help simulate a linear straggle rate for this
// worker which can be set via the STRAGGLE_RATE environment variable
func (worker *WorkerState) straggle() {
	time.Sleep(time.Duration(worker.straggleRate) * time.Millisecond)
}

// sendStatusUpdate is a wrapper function used for communicating status to the coordinator
// based on the progressScore value which should be calculated relatively close to the LATE
// scheduler paper.
func (worker *WorkerState) sendStatusUpdate(progressScore float64, taskType TaskType, taskID int) error {
	statusUpdateArgs := StatusUpdateArgs{
		WorkerID:      worker.uuid,
		TaskType:      taskType,
		TaskID:        taskID,
		ProgressScore: progressScore,
	}
	reply := SuccessReply{}
	if err := call("Coordinator.UpdateTaskStatus", &statusUpdateArgs, &reply, worker.coordinatorAddress); err == nil {
		return nil
	} else if strings.Contains(err.Error(), "connection refused") {
		// if we failed to connect to the server, then we don't care. No need to retry sending status
		return nil
	} else {
		return err
	}
}

// Helper function to facilitate the actual work regarding the Map function job. This function also
// handles sending periodic status updates based on the amount of work that has been completed. There
// are also artificial straggle sleeps placed around in case STRAGGLE_RATE=X has been provided.
func (worker *WorkerState) handleMap(reply WorkerReply, mapf func(string, string) []KeyValue) error {
	progressScore := 0.0
	worker.sendStatusUpdate(progressScore, MapTask, reply.TaskID)
	content, err := readFile(reply.FileName)

	// we will say reading in the file will report some fixed status amount
	progressScore = 0.25
	worker.sendStatusUpdate(progressScore, MapTask, reply.TaskID)

	if err != nil {
		// NOTE: we assume here that the input file is on the local disk to reduce network
		// bandwidth in sending the entire large corpus file at the beginning
		log.Fatal("File is not found on local disk")
	}

	// introduce some additional straggle effect here
	worker.straggle()

	mapResults := mapf(reply.FileName, string(content))

	// we can't introspect the mapf so we have to just report the score after it's done
	progressScore = 0.5
	worker.sendStatusUpdate(progressScore, MapTask, reply.TaskID)

	// Create nReduce temporary files for consistency
	tmpFiles := make([]*os.File, reply.NReduce)
	encoders := make([]*json.Encoder, reply.NReduce)

	for i := 0; i < reply.NReduce; i++ {
		// we work off of temporary files to reduce the complexity and need for locking each intermediate
		// file in the case of backup jobs or workers writing to the same file.
		// The temporary file is then renamed to the true output file name which is an atomic operation
		// and does not require mutexes.
		tmpFile, err := os.CreateTemp(".", fmt.Sprintf("mr-map-tmp-%d-%d-*", reply.TaskID, i))
		if err != nil {
			return err
		}
		tmpFiles[i] = tmpFile
		encoders[i] = json.NewEncoder(tmpFile)
	}

	// Partition KeyValue pairs into buckets same keys get into the same bucket
	reportRate := 5000
	reportCounter := 0
	numResults := float64(len(mapResults))
	for i, kv := range mapResults {
		bucket := ihash(kv.Key) % reply.NReduce
		if err := encoders[bucket].Encode(&kv); err != nil {
			return err
		}

		// report back to the coordinator for every reportRate intervals
		reportCounter = (reportCounter + 1) % reportRate
		if reportCounter == 0 {
			// cap the max progress for this section to be 0.95 so the final renaming section takes
			// the final 0.1 of the progress.
			worker.sendStatusUpdate(progressScore+(float64(i)/numResults)*0.45, MapTask, reply.TaskID)
			worker.straggle()
		}
	}

	// Close and atomically rename temporary files to mr-X-Y
	for i := 0; i < reply.NReduce; i++ {
		tmpName := tmpFiles[i].Name()
		if err := tmpFiles[i].Close(); err != nil {
			return err
		}
		finalName := fmt.Sprintf("mr-%d-%d", reply.TaskID, i)
		if err := os.Rename(tmpName, finalName); err != nil {
			// https://www.youtube.com/watch?v=FEIbpHe75vY
			return err
		}
	}

	// report the final progress back to the coordinator
	progressScore = 1.0
	worker.sendStatusUpdate(progressScore, MapTask, reply.TaskID)

	return nil
}

// Helper function abstraction to handle appending all of the intermediate
// key value pairs from the intermediate data into a global list of all the
// key value pairs for this reduce job.
func updateKVPairs(reader io.Reader, intermediate []KeyValue) []KeyValue {
	dec := json.NewDecoder(reader)
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); err != nil {
			break
		}
		intermediate = append(intermediate, kv)
	}

	return intermediate
}

// Facilitates the work for the actual reduce job. This includes figuring out where to collect data for this reduce
// task id which may already live on this machine. If not, then it calls the other worker to facilitate collecting
// the intermediate files from that worker node. Similar straggle sleeps and status update calls are made to the
// Coordinator periodically according to the LATE scheduler paper.
func (worker *WorkerState) handleReduce(reply WorkerReply, reducef func(string, []string) string) (string, error) {
	progressScore := 0.0
	intermediate := make(map[int][]KeyValue)

	// keep track of files we need to pull from other workers
	mapSet := make(map[string]FileLocation)
	completedMapIdSet := make(map[int]struct{})

	// Read all intermediate files that are currently on disk mr-0-Y ... mr-(NMap-1)-Y
	for i := 0; i < reply.NMap; i++ {
		fileName := fmt.Sprintf("mr-%d-%d", i, reply.TaskID)
		file, err := os.Open(fileName)

		// we will need to get this file from the other workers
		if err != nil {
			loc := reply.FileLocations[i]
			mapSet[loc.WorkerID] = loc
			continue
		}

		intermediate[i] = updateKVPairs(file, intermediate[i])
		completedMapIdSet[i] = struct{}{}

		file.Close()
	}

	// get the files we require from the other workers
	mapSize := float64(len(mapSet))
	idx := 0.0
	for workerId, loc := range mapSet {
		intermediateArgs := IntermediateFileArgs{
			ReduceID: reply.TaskID,
		}
		intermediateReply := IntermediateFileReply{
			BufferedData: make(map[int][]byte),
		}

		gotIntermediateFiles := false
		for i := 0; i < 3; i++ {
			if err := call("WorkerState.GetIntermediateFiles", &intermediateArgs, &intermediateReply, loc.FormatAddress()); err == nil {
				for mapId, fileBytes := range intermediateReply.BufferedData {
					if _, ok := completedMapIdSet[mapId]; ok {
						// if we already did the work for this mapID, skip
						continue
					}
					// update the data from the other worker
					intermediate[mapId] = updateKVPairs(bytes.NewReader(fileBytes), intermediate[mapId])
					completedMapIdSet[mapId] = struct{}{}
				}

				// calculate the progress for this section and report it to the coordinator
				idx += 1
				progressScore = (idx / mapSize) * 0.33333
				worker.sendStatusUpdate(progressScore, ReduceTask, reply.TaskID)
				worker.straggle()
				gotIntermediateFiles = true
				break
			}
			time.Sleep(time.Duration(i) * time.Second)
		}

		// recompute the work for the node we detected was downed
		if !gotIntermediateFiles {
			// if we failed to get the work, we need to tell the coordinator to recompute
			// the work and then we wait and try to get all the data again later
			// hard abort the task
			recomputeArgs := RecomputeWorkArgs{
				WorkerID: workerId,
				ReduceID: reply.TaskID,
			}
			recomputeReply := SuccessReply{}
			if err := call("Coordinator.RecomputeWork", &recomputeArgs, &recomputeReply, worker.coordinatorAddress); err == nil {
				// NOTE: could do something here for if the coordinator reported a failure
				if DEBUG {
					log.Printf("Triggered Recompute Work for ID: %s, %t", workerId, recomputeReply.Success)
				}
			} else {
				// failed to reach the coordinator, ignore this and let the next reduce job report the error
				// to the coordinator when it reaches the same issue
			}

			// hard abort this reduce task
			return "", errors.New("Failed to get intermediate files")
		}
	}

	// copy phase is complete, report 1/3 progress
	progressScore = 0.3333333
	worker.sendStatusUpdate(progressScore, ReduceTask, reply.TaskID)

	// for the sake of simulating the sort phase, we will just say
	// the coalescing between the different files is 1/3 of the work
	// and the rest is 2/3 of the work. Since we are using sort.Slice
	// instead of running the sort ourselves, we can't easily introspect
	// the progress to provide periodic updates, so we will just report
	// it wholesale at the end.

	// coalesce the intermediate keys into a flat structure
	var keyValues []KeyValue
	for _, data := range intermediate {
		keyValues = append(keyValues, data...)
	}

	progressScore = 0.3333333 + (0.3333333 * 0.33333333)
	worker.sendStatusUpdate(progressScore, ReduceTask, reply.TaskID)
	worker.straggle()

	// Sort intermediate key-value pairs by key
	sort.Slice(keyValues, func(i, j int) bool {
		return keyValues[i].Key < keyValues[j].Key
	})

	// sort phase is complete, report 2/3 progress
	progressScore = 0.666666666
	worker.sendStatusUpdate(progressScore, ReduceTask, reply.TaskID)
	worker.straggle()

	// Create temporary output file
	tmpFile, err := os.CreateTemp(".", fmt.Sprintf("mr-reduce-tmp-%d-*", reply.TaskID))
	if err != nil {
		return "", err
	}

	// Group identical keys and call Reduce on each group
	i := 0
	length := len(keyValues)
	reportRate := 5000
	reportCounter := 0
	numResults := float64(length)
	for i < length {
		j := i + 1

		values := []string{keyValues[i].Value}
		for j < length && keyValues[j].Key == keyValues[i].Key {
			values = append(values, keyValues[j].Value)
			j++
		}

		output := reducef(keyValues[i].Key, values)

		// report back to the coordinator for every reportRate intervals
		reportCounter = (reportCounter + 1) % reportRate
		if reportCounter == 0 {
			// cap the max progress for this section to be 0.95 so the final renaming section takes
			// the final 0.1 of the progress.
			worker.sendStatusUpdate(progressScore+(float64(i)/numResults)*0.3333333, ReduceTask, reply.TaskID)
			worker.straggle()
		}

		// Required output format: "%v %v\n"
		fmt.Fprintf(tmpFile, "%v %v\n", keyValues[i].Key, output)

		i = j
	}

	tmpName := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		return "", err
	}

	// report the final status now that each phase is complete
	progressScore = 1.0
	worker.sendStatusUpdate(progressScore, ReduceTask, reply.TaskID)

	finalName := fmt.Sprintf("mr-out-%d", reply.TaskID)
	return finalName, os.Rename(tmpName, finalName)
}

// This function handles the initial work setup for this Worker thread. Look for
// environment variables and use default ones if not supplied. This also attempts to
// register itself with the provided coordinator and if a connection is refused, this
// worker terminates. It will not progress until it can first register itself.
func initializeWorkerState() *WorkerState {
	if debugEnv := os.Getenv("DEBUG"); debugEnv == "true" {
		DEBUG = true
	}

	if unixsockEnv := os.Getenv("UNIXSOCK"); unixsockEnv == "false" {
		UNIXSOCK = false
	}

	ipAddress := os.Getenv("WORKER_IP_ADDR")
	if ipAddress == "" {
		// default to getting the default ip address for the main interface
		ipAddress = getIP()
	} else {
		// validate that this ip address is of valid format
		parsedIP := net.ParseIP(ipAddress)
		// for now we will just force this to be an ipv4 address even though you could
		// use ipv6
		if parsedIP.To4() == nil {
			log.Fatal("WORKER_IP_ADDR is not a valid ipv4 address")
		}
	}

	rpcEnvVar := os.Getenv("WORKER_RPC_PORT")
	isUserSpecifiedPort := true
	if rpcEnvVar == "" {
		rpcEnvVar = DEFAULT_WORKER_RPC_PORT
		isUserSpecifiedPort = false
	}

	servePort, err := strconv.Atoi(rpcEnvVar)
	if err != nil {
		log.Fatal("failed to parse environment var WORKER_RPC_PORT, should be valid port example: WORKER_RPC_PORT=5555")
	}

	coordinatorAddress := os.Getenv("COORDINATOR_ADDRESS")
	if coordinatorAddress == "" {
		coordinatorAddress = DEFAULT_COORDINATOR_ADDRESS
	}

	straggleRate := 0
	if straggleRateEnv := os.Getenv("STRAGGLE_RATE"); straggleRateEnv != "" {
		if rate, err := strconv.Atoi(straggleRateEnv); err == nil {
			straggleRate = rate
		}
	}

	if DEBUG {
		log.Printf("Setup worker with address: %s:%d\nConnecting to coordinator: %s\nWith straggle rate: %d ms\n", ipAddress, servePort, coordinatorAddress, straggleRate)
	}

	worker := WorkerState{
		mapIDs:             []int{},
		servePort:          servePort,
		coordinatorAddress: coordinatorAddress,
		registered:         false,
		straggleRate:       straggleRate,
		jobDone:            false,
	}

	// attempt to setup the default worker rpc server on this port and increment one
	// per attempt until we find a port that works by default
	rpc.Register(&worker)
	rpc.HandleHTTP()

	success := false
	for i := 0; i < 100; i++ {
		// listen for rpc calls from other workers and deliver intermediate files
		if err := worker.server(); err != nil {
			if isUserSpecifiedPort {
				log.Fatalf("Failed to setup listener on port: %s", err)
			}
			// keep incrementing the port until we find a valid port, hopefully...
			worker.servePort += 1
		} else {
			success = true
			break
		}
	}

	if !success {
		log.Fatal("Could not find a port to serve this worker RPC server on. Specify a valid open port")
	}

	// actually register this worker with the coordinator to get uuid information
	args := WorkerRegisterArgs{
		IpAddress: ipAddress,
		Port:      servePort,
	}
	reply := WorkerRegisterReply{}
	connected := false
	for i := 0; i < 3; i++ {
		if err := call("Coordinator.RegisterWorker", &args, &reply, worker.coordinatorAddress); err == nil {
			worker.registered = true
			worker.uuid = reply.WorkerID
			if DEBUG {
				log.Printf("Registered with UUID: %s", worker.uuid)
			}
			connected = true
			break
		} else {
			// linear backoff sleep waiting to connect to Coordinator
			time.Sleep(time.Duration(i) * time.Second)
		}
	}

	if !connected {
		log.Fatal("Failed to register worker with coordinator")
		return nil
	}

	return &worker
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	worker := initializeWorkerState()

	for {
		// introduce some straggle effect if configured
		worker.mu.Lock()
		if worker.jobDone {
			worker.mu.Unlock()
			return
		}
		worker.mu.Unlock()

		args := WorkerArgs{
			WorkerID: worker.uuid,
		}
		reply := WorkerReply{}

		if err := call("Coordinator.GetWork", &args, &reply, worker.coordinatorAddress); err != nil {
			// assume that the coordinator will be restarted promptly at the same address
			time.Sleep(2 * time.Second)
			continue
		}

		worker.straggle()

		switch reply.TaskType {
		case MapTask:
			if err := worker.handleMap(reply, mapf); err == nil {
				completeArgs := WorkerArgs{
					TaskType: MapTask,
					TaskID:   reply.TaskID,
					WorkerID: worker.uuid,
				}
				completeReply := WorkerReply{}

				// add the completed map id to our list of local jobs
				worker.mu.Lock()
				worker.mapIDs = append(worker.mapIDs, reply.TaskID)
				worker.mu.Unlock()

				// keep trying to complete the work until we get a confirmation back from the coordinator
				for {
					if err := call("Coordinator.CompleteWork", &completeArgs, &completeReply, worker.coordinatorAddress); err == nil {
						break
					} else if strings.Contains(err.Error(), "connection refused") {
						time.Sleep(1 * time.Second)
						// we could have been terminated during this time
						worker.mu.Lock()
						if worker.jobDone {
							worker.mu.Unlock()
							return
						}
						worker.mu.Unlock()
					} else {
						break
					}
				}
			}
		case ReduceTask:
			if filename, err := worker.handleReduce(reply, reducef); err == nil {
				if fileData, err := readFile(filename); err == nil {
					completeArgs := WorkerArgs{
						TaskType:       ReduceTask,
						TaskID:         reply.TaskID,
						WorkerID:       worker.uuid,
						ReduceTaskData: fileData,
					}
					completeReply := WorkerReply{}

					// keep trying to complete the work until we get a confirmation back from the coordinator
					for {
						if err := call("Coordinator.CompleteWork", &completeArgs, &completeReply, worker.coordinatorAddress); err == nil {
							break
						} else if strings.Contains(err.Error(), "connection refused") {
							time.Sleep(1 * time.Second)
							// we could have been terminated during this time
							worker.mu.Lock()
							if worker.jobDone {
								worker.mu.Unlock()
								return
							}
							worker.mu.Unlock()
						} else {
							break
						}
					}
				}
			}
		case WaitTask:
			time.Sleep(500 * time.Millisecond)
		case ExitTask:
			return
		}
	}
}

// start a thread that listens for RPCs from other workers and coordinator
func (worker *WorkerState) server() error {
	l, e := net.Listen("tcp", fmt.Sprintf(":%d", worker.servePort))
	if e != nil {
		return e
	}
	go http.Serve(l, nil)
	return nil
}

// GetIntermediateFiles looks up the local intermediate files that were computed as part of the map task ran on
// this worker and reads the file and returns the data.
func (worker *WorkerState) GetIntermediateFiles(args *IntermediateFileArgs, reply *IntermediateFileReply) error {
	worker.mu.Lock()
	defer worker.mu.Unlock()

	// read all of the files associated with this reduce task
	reply.BufferedData = make(map[int][]byte)
	for _, mapId := range worker.mapIDs {
		if content, err := readFile(fmt.Sprintf("mr-%d-%d", mapId, args.ReduceID)); err == nil {
			reply.BufferedData[mapId] = content
		} else {
			return err
		}
	}
	return nil
}

// RPC sent via the coordinator to gracefully terminate all current active workers.
// Calls TerminateJob to notify this Worker that it can stop working because the main
// job has completed. The Worker should continue working until it hears this message
// from the Coordinator so it can distinguish between a Coordinator failure and completion
func (worker *WorkerState) TerminateJob(args *EmptyArgs, reply *SuccessReply) error {
	worker.mu.Lock()
	defer worker.mu.Unlock()

	worker.jobDone = true
	reply.Success = true
	return nil
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}, addr string) error {
	var c *rpc.Client
	var err error
	if UNIXSOCK {
		sockname := coordinatorSock()
		c, err = rpc.DialHTTP("unix", sockname)
	} else {
		c, err = rpc.DialHTTP("tcp", addr)
	}
	if err != nil {
		return err
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	return err
}

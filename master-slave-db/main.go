package main

import (
	"fmt"
	"master-slave-db/common"
	"master-slave-db/master"
	"master-slave-db/slave"
	"time"
)

func main() {
	fmt.Println("=== Master-Slave Database System ===")

	// 1. Initialize Nodes
	mNode := master.NewMasterNode(0, nil)
	sNodes := make(map[int]*slave.SlaveNode)

	for i := 1; i <= 3; i++ {
		sNodes[i] = slave.NewSlaveNode(i)
		sNodes[i].SetMasterChannel(mNode.ReqCh)
		mNode.RegisterSlave(i, sNodes[i].ReqCh)
	}

	// Setup peer connections for election
	for id, s := range sNodes {
		for peerID, peerS := range sNodes {
			if id != peerID {
				s.RegisterPeer(peerID, peerS.ReqCh)
			}
		}
	}

	// 2. Start all nodes concurrently
	go mNode.Start()
	for _, s := range sNodes {
		go s.Start()
	}

	// Give them a moment to start
	time.Sleep(1 * time.Second)

	// 3. Demo: Write Request to a Slave
	fmt.Println("\n--- DEMO: Write Request to Slave 1 ---")
	resCh := make(chan common.Message)
	sNodes[1].ReqCh <- common.Message{
		Type:     common.WriteRequest,
		Key:      "user:1",
		Value:    "Alice",
		ResultCh: resCh,
	}
	<-resCh // wait for write to finish
	time.Sleep(100 * time.Millisecond) // allow replication to finish

	// 4. Demo: Read Request from another Slave
	fmt.Println("\n--- DEMO: Read Request from Slave 2 ---")
	sNodes[2].ReqCh <- common.Message{
		Type:     common.ReadRequest,
		Key:      "user:1",
		ResultCh: resCh,
	}
	<-resCh

	// 5. Demo: Master Failure & Failover
	fmt.Println("\n--- DEMO: Master Killed (Simulating Failure) ---")
	mNode.Stop()

	// Listen for promotion on all slaves
	var promotedSlave *slave.SlaveNode
	promoteSelectChan := make(chan *slave.SlaveNode)

	for _, s := range sNodes {
		go func(sl *slave.SlaveNode) {
			select {
			case p := <-sl.PromoteCh:
				promoteSelectChan <- p
			case <-sl.StopCh:
			}
		}(s)
	}

	promotedSlave = <-promoteSelectChan
	fmt.Printf("\n--- DEMO: Slave %d elected as new Master ---\n", promotedSlave.ID)

	// Stop the promoted slave, it will become the new master
	promotedSlave.Stop()
	delete(sNodes, promotedSlave.ID)

	// Create new master with the old slave's data and ID
	newMaster := master.NewMasterNode(promotedSlave.ID, promotedSlave.Store)
	
	for sID, sNode := range sNodes {
		newMaster.RegisterSlave(sID, sNode.ReqCh)
		sNode.SetMasterChannel(newMaster.ReqCh)
		sNode.RemovePeer(promotedSlave.ID)
		sNode.ResetHeartbeat()
	}

	go newMaster.Start()

	time.Sleep(1 * time.Second)

	// 6. Demo: New write goes to newly promoted Master
	fmt.Printf("\n--- DEMO: New Write to new Master %d ---\n", newMaster.ID)
	newMaster.ReqCh <- common.Message{
		Type:     common.WriteRequest,
		Key:      "user:2",
		Value:    "Bob",
		ResultCh: resCh,
	}
	<-resCh
	time.Sleep(100 * time.Millisecond)

	// Verify sync to remaining slaves
	fmt.Println("\n--- DEMO: Read new key from remaining Slave ---")
	for _, s := range sNodes {
		s.ReqCh <- common.Message{
			Type:     common.ReadRequest,
			Key:      "user:2",
			ResultCh: resCh,
		}
		<-resCh
		break
	}

	fmt.Println("\n=== Demo Complete ===")
}

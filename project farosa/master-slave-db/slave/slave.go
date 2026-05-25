package slave

import (
	"fmt"
	"master-slave-db/common"
	"sync"
	"time"
)

type SlaveNode struct {
	ID            int
	Store         map[string]string
	StoreLock     sync.RWMutex
	ReqCh         chan common.Message
	MasterCh      chan common.Message
	Peers         map[int]chan common.Message
	LastHeartbeat time.Time
	ElectionMut   sync.Mutex
	StopCh        chan struct{}
	Promoted      bool
	PromoteCh     chan *SlaveNode
}

func NewSlaveNode(id int) *SlaveNode {
	return &SlaveNode{
		ID:            id,
		Store:         make(map[string]string),
		ReqCh:         make(chan common.Message, 100),
		Peers:         make(map[int]chan common.Message),
		LastHeartbeat: time.Now(),
		StopCh:        make(chan struct{}),
		PromoteCh:     make(chan *SlaveNode, 1),
	}
}

func (s *SlaveNode) SetMasterChannel(ch chan common.Message) {
	s.MasterCh = ch
}

func (s *SlaveNode) RegisterPeer(id int, ch chan common.Message) {
	s.Peers[id] = ch
}

func (s *SlaveNode) RemovePeer(id int) {
	delete(s.Peers, id)
}

func (s *SlaveNode) Start() {
	fmt.Printf("Slave %d started.\n", s.ID)
	go s.monitorHeartbeat()

	for {
		select {
		case req := <-s.ReqCh:
			switch req.Type {
			case common.ReadRequest:
				s.handleRead(req)
			case common.WriteRequest:
				s.forwardWrite(req)
			case common.Replicate:
				s.handleReplicate(req)
			case common.Heartbeat:
				s.handleHeartbeat(req)
			}
		case <-s.StopCh:
			fmt.Printf("Slave %d stopped.\n", s.ID)
			return
		}
	}
}

func (s *SlaveNode) monitorHeartbeat() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.ElectionMut.Lock()
			timeSince := time.Since(s.LastHeartbeat)
			promoted := s.Promoted
			s.ElectionMut.Unlock()

			if timeSince.Seconds() > common.ElectionTimeout && !promoted {
				fmt.Printf("Slave %d detected Master failure. Initiating election.\n", s.ID)
				s.initiateElection()
			}
		case <-s.StopCh:
			return
		}
	}
}

func (s *SlaveNode) handleRead(req common.Message) {
	s.StoreLock.RLock()
	val, exists := s.Store[req.Key]
	s.StoreLock.RUnlock()

	result := ""
	if exists {
		result = val
	} else {
		result = "Key Not Found"
	}

	fmt.Printf("Slave %d: Read [%s] = %s\n", s.ID, req.Key, result)

	if req.ResultCh != nil {
		req.ResultCh <- common.Message{Type: common.Response, Value: result}
	}
}

func (s *SlaveNode) forwardWrite(req common.Message) {
	fmt.Printf("Slave %d: Forwarding write to master...\n", s.ID)
	if s.MasterCh != nil {
		s.MasterCh <- req
	} else {
		fmt.Printf("Slave %d: Cannot forward write, no master channel set!\n", s.ID)
	}
}

func (s *SlaveNode) handleReplicate(req common.Message) {
	s.StoreLock.Lock()
	s.Store[req.Key] = req.Value
	s.StoreLock.Unlock()
	fmt.Printf("Slave %d: Synced [%s] = %s\n", s.ID, req.Key, req.Value)
}

func (s *SlaveNode) handleHeartbeat(req common.Message) {
	s.ResetHeartbeat()
}

func (s *SlaveNode) ResetHeartbeat() {
	s.ElectionMut.Lock()
	s.LastHeartbeat = time.Now()
	s.ElectionMut.Unlock()
}

func (s *SlaveNode) initiateElection() {
	s.ElectionMut.Lock()
	defer s.ElectionMut.Unlock()

	if s.Promoted {
		return
	}

	lowestID := s.ID
	for peerID := range s.Peers {
		if peerID < lowestID {
			lowestID = peerID
		}
	}

	if lowestID == s.ID {
		s.Promoted = true
		fmt.Printf("Slave %d: I have the lowest ID. Promoting to Master!\n", s.ID)
		s.PromoteCh <- s
	}
}

func (s *SlaveNode) Stop() {
	close(s.StopCh)
}

package master

import (
	"fmt"
	"master-slave-db/common"
	"sync"
	"time"
)

type MasterNode struct {
	ID        int
	Store     map[string]string
	StoreLock sync.RWMutex
	ReqCh     chan common.Message
	Slaves    map[int]chan common.Message
	StopCh    chan struct{}
}

func NewMasterNode(id int, store map[string]string) *MasterNode {
	if store == nil {
		store = make(map[string]string)
	}
	return &MasterNode{
		ID:     id,
		Store:  store,
		ReqCh:  make(chan common.Message, 100),
		Slaves: make(map[int]chan common.Message),
		StopCh: make(chan struct{}),
	}
}

func (m *MasterNode) RegisterSlave(id int, ch chan common.Message) {
	m.Slaves[id] = ch
}

func (m *MasterNode) RemoveSlave(id int) {
	delete(m.Slaves, id)
}

func (m *MasterNode) Start() {
	fmt.Printf("Master %d started.\n", m.ID)
	ticker := time.NewTicker(time.Duration(common.HeartbeatInterval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case req := <-m.ReqCh:
			switch req.Type {
			case common.WriteRequest:
				m.handleWrite(req)
			}
		case <-ticker.C:
			m.broadcastHeartbeat()
		case <-m.StopCh:
			fmt.Printf("Master %d stopped.\n", m.ID)
			return
		}
	}
}

func (m *MasterNode) handleWrite(req common.Message) {
	m.StoreLock.Lock()
	m.Store[req.Key] = req.Value
	m.StoreLock.Unlock()

	fmt.Printf("Master %d: Wrote [%s] = %s\n", m.ID, req.Key, req.Value)

	// Broadcast concurrently
	var wg sync.WaitGroup
	for slaveID, slaveCh := range m.Slaves {
		wg.Add(1)
		go func(sID int, sCh chan common.Message) {
			defer wg.Done()
			sCh <- common.Message{
				Type:  common.Replicate,
				Key:   req.Key,
				Value: req.Value,
			}
			fmt.Printf("Master %d: Replicated to Slave %d concurrently\n", m.ID, sID)
		}(slaveID, slaveCh)
	}
	wg.Wait()

	if req.ResultCh != nil {
		req.ResultCh <- common.Message{Type: common.Response, Value: "Write Successful"}
	}
}

func (m *MasterNode) broadcastHeartbeat() {
	var wg sync.WaitGroup
	for _, slaveCh := range m.Slaves {
		wg.Add(1)
		go func(sCh chan common.Message) {
			defer wg.Done()
			select {
			case sCh <- common.Message{Type: common.Heartbeat, SenderID: m.ID}:
			default:
				// Avoid blocking if slave channel is full/down
			}
		}(slaveCh)
	}
	wg.Wait()
}

func (m *MasterNode) Stop() {
	close(m.StopCh)
}

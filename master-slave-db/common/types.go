package common

type MessageType int

const (
	WriteRequest MessageType = iota
	ReadRequest
	Replicate
	Heartbeat
	Election
	Response
)

type Message struct {
	Type     MessageType
	Key      string
	Value    string
	SenderID int 
	ResultCh chan Message 
}

const (
	HeartbeatInterval = 1 // seconds
	ElectionTimeout   = 3 // seconds
)

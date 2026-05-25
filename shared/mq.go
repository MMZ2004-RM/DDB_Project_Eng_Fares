package shared

// MQMessage represents a message sent through the simulated Message Queue.
type MQMessage struct {
	Operation string      // "insert", "update", "delete", etc.
	Payload   interface{} // the data being replicated
	From      string      // sender node ID
}

// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
// Master pushes replication events; consumer goroutine dispatches to slaves
var MessageQueue = make(chan MQMessage, 100)

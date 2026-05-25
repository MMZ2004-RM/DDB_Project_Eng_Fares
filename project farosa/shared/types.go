package shared

// ده بيمثل عمود في الجدول
type Column struct {
	Name       string `json:"name"`
	Type       string `json:"type"`                  // "string", "int", "float", "bool"
	ForeignKey string `json:"foreign_key,omitempty"` // مثلاً: "users.id"

}

// ده بيمثل الجدول نفسه
type Table struct {
	Name    string              `json:"name"`
	Columns []Column            `json:"columns"`
	Rows    []map[string]string `json:"rows"`
}

// ده بيمثل قاعدة البيانات كلها
type Database struct {
	Name   string           `json:"name"`
	Tables map[string]Table `json:"tables"`
}

// ده بيمثل أي request بتتبعت بين الـ nodes
type Request struct {
	Type     string            `json:"type"` // "INSERT", "UPDATE", "DELETE", etc.
	Table    string            `json:"table"`
	Data     map[string]string `json:"data"`
	Where    map[string]string `json:"where"`
	ShardKey string            `json:"shard_key"`
	Join     *JoinRequest      `json:"join,omitempty"`
}

// ده بيمثل الرد على أي request
type Response struct {
	Success bool        `json:"success"`
	Message string      `json:"message"`
	Data    interface{} `json:"data"`
}

// ده بيمثل معلومات أي node في النظام
type Node struct {
	ID      string `json:"id"`
	Address string `json:"address"` // "http://localhost:8081"
	Role    string `json:"role"`    // "master" أو "slave"
	Alive   bool   `json:"alive"`
}

// جديد: بيتبعت لما Slave يتحول Master
type ElectionMessage struct {
	NewMasterID      string `json:"new_master_id"`
	NewMasterAddress string `json:"new_master_address"`
}

type ShardInfo struct {
	ShardKey   string `json:"shard_key"`
	ShardIndex int    `json:"shard_index"`
	TotalNodes int    `json:"total_nodes"`
}
type JoinRequest struct {
	Table    string `json:"table"`     // الجدول التاني
	On       string `json:"on"`        // مثلاً: "user_id=id"
	JoinType string `json:"join_type"` // "INNER", "LEFT"
}

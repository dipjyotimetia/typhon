package mockserver

// Connections are the listeners' connection counts since the last reset.
type Connections struct {
	HTTP *HTTPConnStats `json:"http,omitempty"`
	GRPC *GRPCConnStats `json:"grpc,omitempty"`
	// HTTPS is the HTTPS listener's, with its TLS handshakes.
	HTTPS *HTTPSConnStats `json:"https,omitempty"`
}

// HTTPConnStats are the shop HTTP listener's connections: accepted since
// the reset, open now, the most open at once, and why the server closed
// them (idle for idleTimeout, past maxRequestsPerConn) or refused them
// (past maxConns: accepted and closed at once, not counted in accepted).
type HTTPConnStats struct {
	Accepted          int64 `json:"accepted"`
	Active            int64 `json:"active"`
	Peak              int64 `json:"peak"`
	ClosedIdle        int64 `json:"closedIdle"`
	ClosedMaxRequests int64 `json:"closedMaxRequests"`
	Refused           int64 `json:"refused"`
}

// GRPCConnStats are the gRPC server's transport connections.
type GRPCConnStats struct {
	Accepted int64 `json:"accepted"`
	Active   int64 `json:"active"`
	Peak     int64 `json:"peak"`
	Closed   int64 `json:"closed"`
}

// WSStats are the WebSocket chat's sessions: open now, the most open at
// once, upgrades refused past maxConns, and how sessions ended, by close
// code (1001 idle or no pong, 1008 slow consumer, 1011-1013 scripted or
// max session) or "client" when the client closed first.
type WSStats struct {
	Active       int64            `json:"active"`
	Peak         int64            `json:"peak"`
	Refused      int64            `json:"refused"`
	ClosesByCode map[string]int64 `json:"closesByCode,omitempty"`
}

// SubscriptionStats are one Pub/Sub subscription's messages since the
// last reset: published to its topic, delivered by a pull, acknowledged,
// dropped past queueLimit, and waiting now. published = delivered +
// backlog + dropped (a reset carries the backlog over as published).
type SubscriptionStats struct {
	Published int64 `json:"published"`
	Delivered int64 `json:"delivered"`
	Acked     int64 `json:"acked"`
	Dropped   int64 `json:"dropped"`
	Backlog   int64 `json:"backlog"`
	// With at-least-once delivery (the pubsub section): deliveries after
	// a message's first (Delivered counts them too), acks lost (the
	// message was delivered again), deliveries whose ack deadline passed,
	// messages dropped past maxDeliveryAttempts, and deliveries waiting
	// for their ack now. Then published = acked + backlog + outstanding +
	// dropped + deadLettered.
	Redelivered  int64 `json:"redelivered,omitempty"`
	Duplicates   int64 `json:"duplicates,omitempty"`
	Expired      int64 `json:"expired,omitempty"`
	DeadLettered int64 `json:"deadLettered,omitempty"`
	Outstanding  int64 `json:"outstanding,omitempty"`
}

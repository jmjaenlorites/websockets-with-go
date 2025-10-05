package hub

import "time"

const (
	outboundQueueSize = 64
	writeWait         = 10 * time.Second
	pingInterval      = 30 * time.Second
	pongTimeout       = 10 * time.Second
	closeWaitTimeout  = 5 * time.Second
)

const (
	pingReasonSendFailure = "ping send failure"
	pingReasonTimeout     = "pong timeout"
)

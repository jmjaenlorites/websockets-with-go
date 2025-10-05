package hub

import (
	"errors"
	"io"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"websockets-with-go/internal/protocol"
)

type client struct {
	conn       *Connection
	hub        *Hub
	send       chan []byte
	once       sync.Once
	remoteAddr string
	room       string
}

func newClient(conn *Connection, hub *Hub, room string) *client {
	return &client{
		conn:       conn,
		hub:        hub,
		send:       make(chan []byte, outboundQueueSize),
		remoteAddr: conn.conn.RemoteAddr().String(),
		room:       room,
	}
}

func (c *client) start() {
	c.conn.startPingLoop(func(reason string) {
		log.Printf("ping watchdog triggered (%s) for %s\n", reason, c.remoteAddr)
		if err := sendCloseFrame(c.conn, protocol.CloseStatusGoingAway, []byte(reason)); err != nil {
			log.Printf("error sending close frame to %s: %v\n", c.remoteAddr, err)
		}
		c.close()
	})
	go c.writePump()
	c.readPump()
}

func (c *client) readPump() {
	defer c.close()

	for {
		frame, err := protocol.GetWebSocketFrame(c.conn.reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("error reading websocket frame from %s: %v\n", c.remoteAddr, err)
			}
			return
		}
		if err := protocol.ValidateWebSocketFrame(frame); err != nil {
			log.Printf("invalid websocket frame from %s: %v\n", c.remoteAddr, err)
			if err := sendCloseFrame(c.conn, protocol.CloseStatusProtocolError, []byte(err.Error())); err != nil {
				log.Printf("error sending protocol error close to %s: %v\n", c.remoteAddr, err)
			}
			return
		}

		switch frame.Opcode {
		case protocol.OpcodeClose:
			c.conn.markCloseReceived()
			if err := handleCloseHandshake(c.conn, frame); err != nil {
				log.Printf("error during close handshake with %s: %v\n", c.remoteAddr, err)
			}
			return
		case protocol.OpcodePing:
			if err := handlePing(c.conn, frame); err != nil {
				log.Printf("error handling ping frame from %s: %v\n", c.remoteAddr, err)
				if err := sendCloseFrame(c.conn, protocol.CloseStatusInternalError, []byte(err.Error())); err != nil {
					log.Printf("error sending close after ping failure to %s: %v\n", c.remoteAddr, err)
				}
				return
			}
			continue
		case protocol.OpcodePong:
			c.conn.handlePong(frame.Payload)
			continue
		}

		if c.conn.isClosing() {
			continue
		}

		if frame.Opcode == protocol.OpcodeText {
			command := strings.ToLower(strings.TrimSpace(string(frame.Payload)))
			switch command {
			case "ping":
				payload := []byte("manual ping " + strconv.FormatInt(time.Now().UnixNano(), 10))
				if len(payload) > 125 {
					payload = payload[:125]
				}
				if err := sendPingFrame(c.conn, payload); err != nil {
					log.Printf("error sending manual ping to %s: %v\n", c.remoteAddr, err)
					if err := sendCloseFrame(c.conn, protocol.CloseStatusGoingAway, []byte(pingReasonSendFailure)); err != nil {
						log.Printf("error sending close after manual ping failure to %s: %v\n", c.remoteAddr, err)
					}
					return
				}
				c.conn.expectPong(payload, pongTimeout, func() {
					if err := sendCloseFrame(c.conn, protocol.CloseStatusInternalError, []byte(pingReasonTimeout)); err != nil {
						log.Printf("error sending close after manual ping timeout to %s: %v\n", c.remoteAddr, err)
					}
					c.close()
				})
				continue
			case "close":
				if err := sendCloseFrame(c.conn, protocol.CloseStatusNormalClosure, []byte("client requested close")); err != nil {
					log.Printf("error sending requested close to %s: %v\n", c.remoteAddr, err)
				}
				return
			}

			payload := append([]byte(nil), frame.Payload...)
			select {
			case c.hub.broadcast <- broadcastMessage{sender: c, payload: payload, room: c.room}:
			case <-c.conn.closed:
				return
			}
		}
	}
}

func (c *client) writePump() {
	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				return
			}
			if err := sendTextFrame(c.conn, msg); err != nil {
				log.Printf("error writing to %s: %v\n", c.remoteAddr, err)
				c.close()
				return
			}
		case <-c.conn.closed:
			return
		}
	}
}

func (c *client) close() {
	c.once.Do(func() {
		c.hub.unregister <- c
	})
}

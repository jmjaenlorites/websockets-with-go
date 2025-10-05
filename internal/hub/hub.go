package hub

import "log"

type broadcastMessage struct {
	sender  *client
	payload []byte
	room    string
}

type Hub struct {
	register   chan *client
	unregister chan *client
	broadcast  chan broadcastMessage
	clients    map[*client]struct{}
	rooms      map[string]map[*client]struct{}
}

func NewHub() *Hub {
	return &Hub{
		register:   make(chan *client),
		unregister: make(chan *client),
		broadcast:  make(chan broadcastMessage),
		clients:    make(map[*client]struct{}),
		rooms:      make(map[string]map[*client]struct{}),
	}
}

func (h *Hub) Run() {
	for {
		select {
		case cl := <-h.register:
			h.clients[cl] = struct{}{}
			if _, ok := h.rooms[cl.room]; !ok {
				h.rooms[cl.room] = make(map[*client]struct{})
			}
			h.rooms[cl.room][cl] = struct{}{}
			log.Printf("client registered: %s room=%s (total: %d room:%d)\n", cl.remoteAddr, cl.room, len(h.clients), len(h.rooms[cl.room]))
		case cl := <-h.unregister:
			if _, ok := h.clients[cl]; ok {
				h.dropClient(cl, "unregister")
			}
		case message := <-h.broadcast:
			h.dispatch(message)
		}
	}
}

func (h *Hub) Serve(conn *Connection, room string) {
	client := newClient(conn, h, room)
	h.register <- client
	client.start()
}

func (h *Hub) dispatch(msg broadcastMessage) {
	roomClients, ok := h.rooms[msg.room]
	if !ok {
		return
	}
	for cl := range roomClients {
		select {
		case cl.send <- msg.payload:
		default:
			h.dropClient(cl, "outbound queue full")
		}
	}
}

func (h *Hub) dropClient(cl *client, reason string) {
	if _, ok := h.clients[cl]; !ok {
		return
	}
	delete(h.clients, cl)
	if roomClients, ok := h.rooms[cl.room]; ok {
		delete(roomClients, cl)
		if len(roomClients) == 0 {
			delete(h.rooms, cl.room)
		}
	}
	close(cl.send)
	cl.conn.shutdown()
	_ = cl.conn.conn.Close()
	log.Printf("client %s disconnected: %s room=%s (total: %d)\n", cl.remoteAddr, reason, cl.room, len(h.clients))
}

package main

import (
	"bufio"
	"log"
	"net"

	"websockets-with-go/internal/hub"
	"websockets-with-go/internal/protocol"
)

func main() {
	h := hub.NewHub()
	go h.Run()

	log.Println("Starting server on port 8080")
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = listener.Close()
		log.Println("Server stopped")
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("accept error:", err)
			continue
		}
		go handleConnection(conn, h)
	}
}

func handleConnection(conn net.Conn, h *hub.Hub) {
	remoteAddr := conn.RemoteAddr().String()
	log.Println("New connection established from", remoteAddr)

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	req := protocol.HandleHTTPHandshake(reader)
	if !protocol.CheckWebsocketConnection(req) {
		writer.WriteString("HTTP/1.1 400 Bad Request\r\n\r\n")
		_ = writer.Flush()
		_ = conn.Close()
		log.Println("Websocket connection not detected from", remoteAddr)
		return
	}

	accept := protocol.CalculateWebSocketAccept(req)
	writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	writer.WriteString("Upgrade: websocket\r\n")
	writer.WriteString("Connection: Upgrade\r\n")
	writer.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	writer.WriteString("\r\n")
	if err := writer.Flush(); err != nil {
		log.Println("error writing handshake response:", err)
		_ = conn.Close()
		return
	}

	room := protocol.RoomFromRequest(req)
	connection := hub.NewConnection(conn, reader, writer)

	h.Serve(connection, room)

	log.Println("Connection closed from", remoteAddr)
}

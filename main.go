package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"io"
	"log"
	"net"
	"strings"
)

func main() {
	defer log.Println("Program ended")
	log.Println("Starting server on port 8080")
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	defer log.Println("Server stopped")
	log.Println("Server started on port 8080")
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go handleConn(conn)
	}
}

func handleConn(conn net.Conn) {
	defer conn.Close()  // defer is used to close the connection after the function returns
	defer log.Println("Connection closed from", conn.RemoteAddr())
	log.Println("New connection established from", conn.RemoteAddr())

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	// Check if the connection is a websocket connection
	httpRequest := handleHTTPHandshake(reader)
	if !checkWebsocketConnection(httpRequest) {
		writer.WriteString("HTTP/1.1 400 Bad Request\r\n\r\n")
		writer.Flush()
		log.Println("Websocket connection not detected from", conn.RemoteAddr())
		return
	}

	log.Println("Websocket connection detected from", conn.RemoteAddr())

	// Send handshake response
	accept := calculateWebSocketAccept(httpRequest)
	writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	writer.WriteString("Upgrade: websocket\r\n")
	writer.WriteString("Connection: Upgrade\r\n")
	writer.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	writer.WriteString("\r\n")
	writer.Flush()

	// Keep connection alive
	for {
		_, err := reader.ReadString('\n')
		if err == io.EOF {
			return
		}
	}
}

func handleHTTPHandshake(reader *bufio.Reader) HTTPRequest {
	fullMessage := ""
	for {
		message, err := reader.ReadString('\n')
		if err == io.EOF {
			return HTTPRequest{}
		} else if err != nil {
			log.Fatal(err)
			return HTTPRequest{}
		}
		fullMessage += message
		if strings.HasSuffix(fullMessage, "\r\n\r\n") {
			break
		}
	}

	log.Println("HTTP request:", fullMessage)

	lines := strings.Split(fullMessage, "\r\n")
	httpMethod := strings.Split(lines[0], " ")[0]
	httpURL := strings.Split(lines[0], " ")[1]
	httpVersion := strings.Split(lines[0], " ")[2]

	headers := make(map[string]string)
	for _, line := range lines[1:] {
		if line == "\r\n" || line == "" {
			break
		}
		header := strings.Split(line, ": ")
		headers[header[0]] = header[1]
	}

	return HTTPRequest{httpMethod: httpMethod, httpURL: httpURL, httpVersion: httpVersion, headers: headers}
}

type HTTPRequest struct {
	httpMethod string
	httpURL string
	httpVersion string
	headers map[string]string
}

func checkWebsocketConnection(httpRequest HTTPRequest) bool {
	if httpRequest.httpMethod != "GET" {
		return false
	}
	if httpRequest.httpVersion != "HTTP/1.1" {
		return false
	}
	if httpRequest.headers["Upgrade"] != "websocket" {
		return false
	}
	if httpRequest.headers["Connection"] != "Upgrade" {
		return false
	}
	if httpRequest.headers["Sec-WebSocket-Key"] == "" {
		return false
	}
	if httpRequest.headers["Sec-WebSocket-Version"] != "13" {
		return false
	}
	return true
}

func calculateWebSocketAccept(httpRequest HTTPRequest) string {
	accept := httpRequest.headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	accept_hash := sha1.Sum([]byte(accept))
	return base64.StdEncoding.EncodeToString(accept_hash[:])
}
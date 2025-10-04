package main

import (
	"bufio"
	"io"
	"log"
	"net"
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
	defer conn.Write([]byte("Connection closed\n"))  // defer is used to write the connection closed message after the function returns
	defer log.Println("Connection closed from", conn.RemoteAddr())
	log.Println("New connection established from", conn.RemoteAddr())
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	writer.WriteString("Welcome to the server\n")
	writer.Flush()
	for {
		message, err := reader.ReadString('\n')  // We will read until we get a newline character
		if err == io.EOF {
			return
		} else if err != nil {
			log.Fatal(err)
		}
		writer.WriteString("Echoing back: " + message)  // We will echo back the message
		writer.Flush()
	}
}

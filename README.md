# 🧩 Hito 0 — Servidor TCP básico (Echo)

## 🎯 Objetivo
El propósito de este primer hito es crear la base sobre la que construiremos el servidor WebSocket desde cero.  
Implementaremos un servidor TCP simple capaz de aceptar conexiones y responder con un **echo** de los mensajes recibidos.

## 🧠 Qué se aprende en este hito
- Cómo escuchar un puerto TCP con `net.Listen`.
- Qué es un *listener* y qué representa un `net.Conn`.
- Cómo usar **goroutines** para manejar múltiples conexiones concurrentes.
- Qué hace `defer` y cómo asegurar que una conexión se cierre correctamente.
- Cómo leer datos del cliente (stream de bytes) y decidir cuándo un mensaje está completo.
- Cómo escribir una respuesta al cliente y mantener el socket abierto.

## ⚙️ Estructura del proyecto
```
websockets-with-go/
├── cmd/
│   └── server/
│       └── main.go       # Punto de entrada: servidor TCP básico
├── internal/
│   └── netutil/          # (opcional) utilidades de red y lectura
└── README.md
```

## 🚀 Comportamiento esperado
1. El servidor escucha en el puerto `:8080`.
2. Cuando un cliente se conecta, se lanza una nueva goroutine que maneja esa conexión.
3. El servidor lee datos hasta detectar un salto de línea (`\n`).
4. Responde con el mismo texto, precedido opcionalmente de “echo:”.
5. Cuando el cliente se desconecta, el servidor lo detecta y libera el recurso.

## 🧪 Cómo probarlo
En una terminal:
```bash
go run ./cmd/server
```

En otra:
```bash
nc localhost 8080
```

Escribe cualquier línea y presiona *Enter*.  
El servidor debe responder con el mismo mensaje.

Salida esperada:
```
> hola
< echo: hola
```

## 🧱 Qué viene después
En el **Hito 1**, sobre esta misma base:
- Añadiremos la lógica para leer y parsear una **petición HTTP**.
- Implementaremos el **handshake HTTP → WebSocket**.
- Mantendremos la conexión viva para intercambiar frames binarios.

---

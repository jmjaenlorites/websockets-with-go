# 🧩 Hito 1 — Handshake HTTP → WebSocket

## 🎯 Objetivo
El propósito de este hito es implementar el **handshake de WebSocket**, que es el proceso mediante el cual una conexión HTTP estándar se "actualiza" a una conexión WebSocket persistente.

## 🧠 Qué se aprende en este hito
- Cómo leer y parsear una **petición HTTP** entrante.
- Validar las cabeceras (`headers`) clave para una negociación WebSocket: `Upgrade`, `Connection`, `Sec-WebSocket-Key`, etc.
- Qué es y para qué sirve la cabecera `Sec-WebSocket-Key`.
- Cómo generar la respuesta `Sec-WebSocket-Accept` utilizando los algoritmos **SHA-1** y **Base64**.
- Cómo construir y enviar una respuesta `HTTP/1.1 101 Switching Protocols` para confirmar la actualización.
- Mantener la conexión abierta tras el handshake para la futura comunicación bidireccional.

## ⚙️ Estructura del proyecto
```
websockets-with-go/
├── go.mod
├── main.go       # Lógica del servidor y handshake
└── README.md
```

## 🚀 Comportamiento esperado
1. El servidor escucha en el puerto `:8080`.
2. Cuando un cliente se conecta, el servidor lee la petición HTTP inicial.
3. Valida que la petición contenga las cabeceras necesarias para un upgrade a WebSocket.
4. Si la validación es exitosa, calcula la clave `Sec-WebSocket-Accept` a partir de la `Sec-WebSocket-Key` del cliente.
5. Responde con un código de estado `101 Switching Protocols` y las cabeceras correspondientes.
6. La conexión TCP subyacente se mantiene abierta, lista para el intercambio de frames de WebSocket.
7. Si no es una petición WebSocket válida, responde con un `400 Bad Request`.

## 🧪 Cómo probarlo
Dado que el servidor ahora espera un handshake de WebSocket, no podemos usar `nc` como antes. La forma más sencilla de probarlo es con `wscat -c ws://localhosy:8080/`

Si todo va bien, deberías ver el mensaje de "Conexión WebSocket establecida correctamente" en la consola.

## 🧱 Qué viene después
En el **Hito 2**, sobre esta misma base:
- Implementaremos el **enmarcado de datos** (framing).
- Aprenderemos a leer y decodificar los frames que envíe el cliente.
- Enviaremos nuestros propios frames de texto al cliente.
- Manejaremos el cierre de la conexión iniciado por el cliente.

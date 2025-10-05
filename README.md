# 🧩 Hito 4 — Broadcast y Multi-cliente

## 🎯 Objetivo
Construir un **hub de broadcast** que permita a varios clientes WebSocket intercambiar mensajes en tiempo real, manteniendo la coreografía de control (`ping/pong/close`) y aplicando backpressure para aislar clientes lentos o caídos.

## 🧠 Qué se aprende en este hito
- Diseñar un **hub** concurrente (`register`, `unregister`, `broadcast`) que nunca toca el socket: sólo orquesta canales y mapas de clientes.
- Separar cada cliente en dos goroutines (lectura y escritura) con una **cola acotada** (`send`), evitando bloqueos entre peers.
- Aplicar políticas de backpressure: al llenar la cola, el cliente se desconecta sin afectar al resto; los `write deadline` cortan a los lentos.
- Mantener la coreografía de control: `ping/pong` automáticos, watchdog periódico, cierre limpio con timers y estados `closing/closed` compartidos en un `connectionContext`.
- Ejecutar comandos interactivos (`ping`, `close`) desde cualquier cliente para disparar acciones en el servidor sin romper el broadcast.

## ⚙️ Estructura del proyecto
```
websockets-with-go/
├── go.mod
├── main.go   # Handshake, hub, cliente, control frames y broadcast
└── README.md
```

## 🚀 Comportamiento esperado
1. El servidor levanta un hub que registra clientes y reparte los mensajes de texto a todos (incluido el emisor).
2. Cada conexión mantiene un watchdog de `Ping` periódico y responde a los `Ping` entrantes con su `Pong` correspondiente.
3. Si un cliente llena su cola de salida o no responde a los `Ping`, el servidor inicia un cierre limpio y libera recursos.
4. La llegada de un `Close` se propaga sólo al cliente emisor; el resto continúa funcionando.
5. Los comandos `ping`/`close` enviados como texto siguen funcionando en modo multi-cliente.

## 🧪 Cómo probarlo
1. Arranca el servidor:
   ```bash
   go run .
   ```
2. Conecta dos terminales con `wscat`:
   ```bash
   npx wscat -c ws://localhost:8080
   ```
3. Pruebas sugeridas:
   - Escribe texto en la terminal A → verás eco en A y broadcast en B.
   - Envía `ping` desde A → observa el `Pong` y el `Ping` emitido por el servidor sin interrumpir a B.
   - Envía `close` desde A → A se cierra con código 1000, B permanece conectado.
   - Simula lentitud en B (no leer) → tras llenar la cola, el hub desconecta B y A sigue operativa.

## 🧱 Qué viene después
- Introducir **rooms** o canales temáticos basados en la URL del handshake.
- Añadir autenticación o integración con un backend de dominio.
- Explorar fragmentación de frames, extensiones (compresión) o TLS.

---
Con este hito completado, el servidor soporta múltiples clientes activos, mantiene la salud de cada conexión y difunde mensajes de forma eficiente y segura.

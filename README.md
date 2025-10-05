# 🧩 Hito 2 — Decodificación de Frames y Echo

## 🎯 Objetivo
El propósito de este hito es implementar la lógica para leer, decodificar y responder a los **frames de WebSocket**. Un frame es la unidad básica de datos en el protocolo WebSocket y tiene una estructura binaria específica que debemos interpretar.

En este hito, leeremos los frames que nos envíe el cliente, los decodificaremos y responderemos con un "eco", es decir, enviaremos de vuelta el mismo contenido.

## 🧠 Qué se aprende en este hito
- Cómo leer y parsear la **estructura binaria de un frame** de WebSocket.
- Interpretar los bits clave de la cabecera: `FIN`, `OPCODE`, `MASK` y `Payload length`.
- Manejar las **longitudes de payload extendidas** (cuando el campo de 7 bits no es suficiente).
- Leer la **clave de enmascaramiento** (`masking key`) que los clientes deben usar.
- Aplicar la operación `XOR` para **desenmascarar el payload** y obtener los datos originales.
- Construir un frame de respuesta sin enmascarar (`MASK=0`), como requiere el protocolo para los mensajes del servidor.
- Mantener la conexión abierta para un intercambio continuo de mensajes.

## ⚙️ Estructura del proyecto
La estructura no cambia respecto al hito anterior. Toda la lógica reside en `main.go`.

```
websockets-with-go/
├── go.mod
├── main.go       # Lógica del servidor, handshake y decodificación de frames
└── README.md
```

## 🚀 Comportamiento esperado
1. El servidor completa el handshake de WebSocket como en el hito anterior.
2. Tras el handshake, el servidor entra en un bucle para leer frames de datos.
3. Por cada frame recibido del cliente:
    a. Lee y decodifica la cabecera del frame.
    b. Extrae la longitud del payload y la masking key.
    c. Lee el payload y lo desenmascara aplicando el algoritmo XOR.
    d. Construye un nuevo frame de texto (`OPCODE=1`) con el mismo payload.
    e. Envía el nuevo frame al cliente.
4. La conexión permanece abierta, permitiendo múltiples intercambios de mensajes.

## 🧪 Cómo probarlo
Puedes usar `wscat` para conectar con el servidor. Una vez conectado, cualquier texto que escribas y envíes deberá ser devuelto por el servidor.

En una terminal, ejecuta el servidor:
```bash
go run main.go
```

En otra terminal, conéctate con `wscat`:
```bash
wscat -c ws://localhost:8080/
```

Salida esperada en `wscat`:
```
Connected (press CTRL+C to quit)
> hola
< hola
> este es un mensaje de prueba
< este es un mensaje de prueba
```

## 🧱 Qué viene después
En el **Hito 3**:
- Implementaremos un **hub central** para gestionar múltiples clientes.
- Reenviaremos los mensajes de un cliente a todos los demás clientes conectados (broadcast).
- Manejaremos la conexión y desconexión de clientes de forma segura.

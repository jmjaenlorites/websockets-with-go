# 🧩 Hito 3 — Control Frames, Heartbeats y Cierre Limpio

## 🎯 Objetivo
Implementar la coreografía completa de control en un servidor WebSocket escrito “a pulso”: gestionar frames `ping`, `pong` y `close`, vigilar el estado de la conexión y garantizar cierres robustos sin enviar datos una vez iniciada la secuencia de apagado.

## 🧠 Qué se aprende en este hito
- Diferenciar el flujo de datos (`Text / Binary`) del de control (`Ping`, `Pong`, `Close`).
- Construir un **watchdog** que emite `Ping` periódicos, espera el `Pong` en un timeout configurable y reacciona si falla.
- Responder automáticamente a `Ping` con `Pong` reutilizando el payload enmascarado por el cliente.
- Iniciar y completar la coreografía de cierre: enviar `Close` con código y razón, esperar la respuesta, cancelar timers y evitar escribir tras entrar en `closing`.
- Modelar el estado de la conexión (`closing`, `closed`) y coordinar escrituras concurrentes mediante un contexto compartido con mutex y temporizadores.

## ⚙️ Estructura del proyecto
```
websockets-with-go/
├── go.mod
├── main.go   # Handshake + frames + control frames + watchdog de cierre
└── README.md
```

## 🚀 Comportamiento esperado
1. Tras el handshake, el servidor entra en un bucle que distingue control/data.
2. Frames `Ping` → `Pong` inmediato con el mismo payload y reinicio del watchdog.
3. Frames `Pong` → validación del payload para cancelar el timeout pendiente.
4. Frames `Close` → respuesta única con `Close`, armado de timer de espera (`closeWaitTimeout`) y fin de la conexión.
5. Un `ping loop` servidor envía `Ping` cada `pingInterval`, espera `Pong` (`pongTimeout`) y provoca un cierre limpio si no llega o si falla la escritura.
6. Comandos de texto especiales (`ping`, `close`) permiten disparar manualmente esas acciones desde clientes como `wscat`.
7. Una vez en estado `closing`, sólo se procesan frames de control; el resto se ignora para respetar la RFC.

## 🧪 Cómo probarlo
1. Arranca el servidor:
   ```bash
   go run .
   ```
2. Conéctate con `wscat`:
   ```bash
   npx wscat -c ws://localhost:8080
   ```
3. Pruebas sugeridas:
   - Envía texto cualquiera → el servidor lo devuelve (eco).
   - Envía `ping` → observarás un `Pong` inmediato y el `Ping` emitido por el servidor.
   - Envía `close` → la conexión se cerrará con código 1000 y sin más tráfico posterior.
   - Espera sin actividad → cada 30 s el servidor envía un `Ping`; cierra abruptamente la terminal para ver el cierre forzado por watchdog.

## 🧱 Qué viene después
- Añadir soporte para múltiples clientes y un hub de broadcast.
- Implementar autenticación o canales temáticos sobre la misma infraestructura.
- Explorar fragmentación de frames, extensiones (permessage-deflate) o TLS.

---
Este hito completa la parte “viva” del protocolo WebSocket: desde aquí, el foco se puede desplazar a la coordinación de varios clientes o a la integración con aplicaciones reales.

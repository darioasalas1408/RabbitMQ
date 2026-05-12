# RabbitMQ con .NET 9

Proyecto de aprendizaje de RabbitMQ construido en .NET 9. Cubre los patrones principales de mensajería: Default Exchange, Pub/Sub (Fanout), Topic Exchange, Dead Letter Queue y Work Queues.

## Stack

- .NET 9
- RabbitMQ.Client 7.x (async nativo)
- Docker Compose (RabbitMQ con Management UI)
- ASP.NET Core Web API + Scalar UI
- Worker Service (BackgroundService)

## Requisitos

- [.NET 9 SDK](https://dotnet.microsoft.com/download)
- [Docker Desktop](https://www.docker.com/products/docker-desktop)

## Arrancar

```bash
# 1. Levantar RabbitMQ
docker compose up -d

# 2. Lanzar la API (en una terminal)
cd PedidosApi
dotnet run

# 3. Lanzar el Worker (en otra terminal)
cd PedidosWorker
dotnet run
```

- API: http://localhost:5246
- Scalar UI: http://localhost:5246/scalar/v1
- RabbitMQ Management: http://localhost:15672 (admin / admin123)

> Con VS Code: usar el compound **"API + Worker"** en el panel de Run & Debug. El Worker abre una ventana externa para ver su output.

---

## Estructura

```
RabbitMQ/
├── docker-compose.yml
├── Producer/          # Consola: publica mensajes de texto a la queue "pedidos"
├── Consumer/          # Consola: consume y ACKea mensajes de "pedidos"
├── PedidosApi/        # Web API: endpoints REST que publican a RabbitMQ
│   ├── Controllers/PedidosController.cs
│   ├── Services/IRabbitMQPublisher.cs
│   ├── Services/RabbitMQPublisher.cs
│   └── Models/Pedido.cs
└── PedidosWorker/     # Worker Service: consumers de todos los patrones
    ├── Program.cs
    ├── Worker.cs                  # PedidosConsumerWorker (Default Exchange)
    ├── FanoutWorkerBase.cs        # Base para Fanout workers
    ├── EmailWorker.cs
    ├── AuditoriaWorker.cs
    ├── StockWorker.cs
    ├── TopicWorkerBase.cs         # Base para Topic workers
    ├── AlertasTopicWorker.cs
    ├── RegistroTopicWorker.cs
    ├── MonitorTopicWorker.cs
    ├── DlqMainWorker.cs           # Worker principal con DLQ configurada
    ├── DlqDeadLetterWorker.cs     # Consumer de mensajes muertos
    └── WorkQueueWorker.cs         # 3 consumers en paralelo (fair dispatch)
```

---

## Patrones implementados

### 1. Default Exchange

El exchange por defecto de RabbitMQ. Rutea mensajes directamente a la queue cuyo nombre coincide con el routing key.

```
Publisher → [Default Exchange] → queue "pedidos" → PedidosConsumerWorker
```

**Endpoints:**
```
POST /api/pedidos
{ "cliente": "Juan", "producto": "Laptop", "cantidad": 2 }
```

**Conceptos clave:**
- `QueueDeclare` — idempotente, crea la queue si no existe
- `durable: true` + `Persistent: true` — sobreviven reinicios del broker
- `BasicAck` / `BasicNack` — confirmación manual de procesamiento
- `prefetchCount: 1` — el consumer no recibe el siguiente mensaje hasta ACKear el actual

---

### 2. Pub/Sub — Fanout Exchange

Un Fanout Exchange copia el mensaje a **todas** las queues vinculadas. El routing key se ignora. Ideal para notificaciones donde múltiples sistemas deben reaccionar al mismo evento.

```
Publisher → exchange "pedidos.eventos" (fanout)
               ├── queue "pedidos.email"     → EmailWorker     (200ms)
               ├── queue "pedidos.auditoria" → AuditoriaWorker (100ms)
               └── queue "pedidos.stock"     → StockWorker     (300ms)
```

**Endpoint:**
```
POST /api/pedidos/evento
{ "cliente": "Juan", "producto": "Laptop", "cantidad": 2 }
```

**Conceptos clave:**
- `ExchangeDeclare` con `type: fanout`
- `QueueBind` — conecta una queue al exchange (binding)
- `routingKey: ""` — fanout lo ignora completamente
- `FanoutWorkerBase` — clase base que encapsula la lógica de binding; cada subclase solo define `QueueName` y `ProcesarAsync`

---

### 3. Topic Exchange

Un Topic Exchange rutea por routing key usando patrones con wildcards. Permite suscripciones selectivas.

```
Publisher → exchange "pedidos.topic" (topic)
  routing key: "pedidos.{prioridad}"
               ├── binding "pedidos.urgente" → AlertasTopicWorker   (exacto)
               ├── binding "pedidos.#"       → RegistroTopicWorker  (# = todo)
               └── binding "*.urgente"       → MonitorTopicWorker   (* = una palabra)
```

| Wildcard | Significado | Ejemplo |
|---|---|---|
| `*` | exactamente una palabra | `pedidos.*` → `pedidos.urgente` ✅, `pedidos.nuevo.urgente` ❌ |
| `#` | cero o más palabras | `pedidos.#` → `pedidos.urgente` ✅, `pedidos.nuevo.urgente` ✅ |

**Endpoint:**
```
POST /api/pedidos/evento-topic
{ "cliente": "Juan", "producto": "Laptop", "cantidad": 2, "prioridad": "urgente" }
```

Con `prioridad: urgente` → los 3 workers reciben el mensaje.  
Con `prioridad: normal` → solo `RegistroTopicWorker` lo recibe.

**Conceptos clave:**
- El publisher envía una routing key concreta (`pedidos.urgente`)
- Los patrones viven en los **bindings**, no en el publisher
- `args.RoutingKey` en el consumer tiene la clave exacta con la que se publicó

---

### 4. Dead Letter Queue (DLQ)

Cuando un mensaje no puede ser procesado, en lugar de perderse va a una queue especial (DLQ).

```
Publisher → queue "pedidos.dlq.main" ──[NACK requeue:false]──→ queue "pedidos.dlq.dead"
                    ↓                                                      ↓
             DlqMainWorker                                    DlqDeadLetterWorker
          (procesa o rechaza)                              (loguea el mensaje muerto)
```

Un mensaje se convierte en dead letter cuando:
- `BasicNack` con `requeue: false`
- TTL del mensaje expira (`x-message-ttl`)
- La queue supera su límite de longitud (`x-max-length`)

La DLQ se configura con argumentos en la queue principal:

```csharp
var args = new Dictionary<string, object?>
{
    { "x-dead-letter-exchange",    "" },           // Default Exchange
    { "x-dead-letter-routing-key", "pedidos.dlq.dead" }
};
```

**Endpoint:**
```
POST /api/pedidos/dlq-test
{ "cliente": "Juan", "producto": "Laptop", "cantidad": 1, "forzarError": true }
```

Con `forzarError: true` → NACK → va a la DLQ → `DlqDeadLetterWorker` lo recibe con el header `x-death`.  
Con `forzarError: false` → procesamiento normal → ACK.

**Conceptos clave:**
- La configuración DLQ vive en la **queue**, no en el publisher ni en el consumer
- RabbitMQ agrega el header `x-death` con metadata: origen, razón, count
- El publisher no puede re-declarar la queue sin los mismos args (error 406) → usar `PublicarDirectoAsync`

---

### 5. Work Queues — Fair Dispatch

Múltiples instancias del mismo consumer compiten por los mensajes de una queue. Cada mensaje lo procesa **uno solo**. El worker más rápido procesa más mensajes (fair dispatch).

```
Publisher → queue "pedidos.work"
               ├── Worker-1 (100ms) ← toma el siguiente mensaje en cuanto termina
               ├── Worker-2 (300ms)
               └── Worker-3 (700ms) ← procesa menos porque tarda más
```

**Endpoint:**
```
POST /api/pedidos/rafaga
{ "cliente": "Ana", "producto": "Item", "cantidad": 1, "numMensajes": 9 }
```

**Conceptos clave:**
- `prefetchCount: 1` por consumer es la clave — sin él sería round-robin ciego
- Cada consumer tiene su propio `IChannel` (liviano); todos comparten la misma `IConnection` TCP
- En producción equivaldría a escalar horizontalmente con múltiples pods/procesos
- `WorkQueueWorker` lanza los 3 consumers con `Task.WhenAll` desde un solo `BackgroundService`

---

## Conceptos generales

| Concepto | Descripción |
|---|---|
| Connection | Socket TCP al broker. Costosa — una por app (Singleton) |
| Channel | Canal lógico dentro de la conexión. Liviano — uno por consumer/publish |
| Exchange | Punto de entrada de mensajes. Decide a qué queues enviarlos |
| Queue | Buffer donde se acumulan los mensajes hasta que un consumer los toma |
| Binding | Regla que conecta un Exchange con una Queue (con routing key o patrón) |
| ACK | Confirmación de que el mensaje fue procesado. El broker lo elimina |
| NACK requeue:true | Devuelve el mensaje a la queue para reintento |
| NACK requeue:false | Descarta el mensaje (o lo manda a DLQ si está configurada) |
| durable queue | Sobrevive reinicios del broker |
| persistent message | Se escribe a disco — no se pierde si el broker cae |

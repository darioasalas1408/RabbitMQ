using Microsoft.AspNetCore.Mvc;
using PedidosApi.Models;
using PedidosApi.Services;


namespace PedidosApi.Controllers;

[ApiController]
[Route("api/[controller]")]
public class PedidosController : ControllerBase
{
    private readonly IRabbitMQPublisher _publisher;
    private readonly ILogger<PedidosController> _logger;

    public PedidosController(IRabbitMQPublisher publisher, ILogger<PedidosController> logger)
    {
        _publisher = publisher;
        _logger = logger;
    }

    [HttpPost]
    public async Task<IActionResult> CrearPedido([FromBody] CrearPedidoRequest request)
    {
        var evento = new PedidoEvento(
            Id: Guid.NewGuid(),
            Cliente: request.Cliente,
            Producto: request.Producto,
            Cantidad: request.Cantidad,
            FechaCreacion: DateTime.UtcNow);

        await _publisher.PublicarAsync("pedidos", evento);

        _logger.LogInformation("Pedido publicado: {PedidoId} para {Cliente}", evento.Id, evento.Cliente);

        // 202 Accepted: el pedido fue recibido y encolado, pero aún no procesado
        return Accepted(new { evento.Id, Mensaje = "Pedido encolado correctamente" });
    }

    // --- CONCEPTO: Pub/Sub con Fanout Exchange ---
    // Este endpoint publica a un exchange "pedidos.eventos".
    // RabbitMQ copia el mensaje a TODAS las queues bindeadas al exchange:
    // pedidos.email, pedidos.auditoria, pedidos.stock → se procesan en paralelo.
    [HttpPost("evento")]
    public async Task<IActionResult> PublicarEvento([FromBody] CrearPedidoRequest request)
    {
        var evento = new PedidoEvento(
            Id: Guid.NewGuid(),
            Cliente: request.Cliente,
            Producto: request.Producto,
            Cantidad: request.Cantidad,
            FechaCreacion: DateTime.UtcNow);

        await _publisher.PublicarAExchangeAsync("pedidos.eventos", evento);

        _logger.LogInformation("Evento publicado al exchange: {PedidoId}", evento.Id);

        return Accepted(new { evento.Id, Mensaje = "Evento publicado a todos los suscriptores" });
    }

    // --- CONCEPTO: Topic Exchange ---
    // El routing key se construye como "pedidos.{prioridad}".
    // Cada worker suscriptor tiene un binding con un patrón distinto:
    //   AlertasTopicWorker  → "pedidos.urgente"  (exacto)
    //   RegistroTopicWorker → "pedidos.#"        (# = todos los pedidos)
    //   MonitorTopicWorker  → "*.urgente"        (* = cualquier sistema urgente)
    [HttpPost("evento-topic")]
    public async Task<IActionResult> PublicarEventoTopic([FromBody] CrearPedidoTopicRequest request)
    {
        var routingKey = $"pedidos.{request.Prioridad.ToLower()}";

        var evento = new PedidoEvento(
            Id: Guid.NewGuid(),
            Cliente: request.Cliente,
            Producto: request.Producto,
            Cantidad: request.Cantidad,
            FechaCreacion: DateTime.UtcNow);

        await _publisher.PublicarATopicExchangeAsync("pedidos.topic", routingKey, evento);

        _logger.LogInformation("Evento topic publicado: {PedidoId} | key: {Key}", evento.Id, routingKey);

        return Accepted(new { evento.Id, RoutingKey = routingKey, Mensaje = "Evento publicado al exchange topic" });
    }

    // --- CONCEPTO: Dead Letter Queue ---
    // ForzarError: true  → DlqMainWorker hace NACK requeue:false → RabbitMQ lo manda a la DLQ
    // ForzarError: false → DlqMainWorker procesa normalmente y hace ACK
    //
    // Usamos PublicarDirectoAsync (sin QueueDeclare) porque la queue fue declarada
    // por DlqMainWorker con argumentos de DLQ. Re-declararla sin esos args causaría error 406.
    [HttpPost("dlq-test")]
    public async Task<IActionResult> PublicarDlqTest([FromBody] CrearPedidoDlqRequest request)
    {
        var evento = new PedidoEventoDlq(
            Id: Guid.NewGuid(),
            Cliente: request.Cliente,
            Producto: request.Producto,
            Cantidad: request.Cantidad,
            FechaCreacion: DateTime.UtcNow,
            ForzarError: request.ForzarError);

        await _publisher.PublicarDirectoAsync("pedidos.dlq.main", evento);

        _logger.LogInformation("DLQ test publicado: {Id} | ForzarError: {ForzarError}", evento.Id, evento.ForzarError);

        return Accepted(new { evento.Id, evento.ForzarError, Mensaje = "Mensaje encolado en pedidos.dlq.main" });
    }

    // --- CONCEPTO: Work Queues ---
    // Publica N mensajes a la misma queue. Múltiples instancias del mismo worker
    // compiten por los mensajes: cada mensaje lo procesa UNO SOLO.
    // Con prefetchCount: 1, el worker más rápido toma el siguiente mensaje en cuanto
    // termina — fair dispatch, no round-robin estricto.
    [HttpPost("rafaga")]
    public async Task<IActionResult> PublicarRafaga([FromBody] CrearRafagaRequest request)
    {
        var ids = new List<Guid>();

        for (int i = 0; i < request.NumMensajes; i++)
        {
            var evento = new PedidoEvento(
                Id: Guid.NewGuid(),
                Cliente: request.Cliente,
                Producto: $"{request.Producto}-{i + 1}",
                Cantidad: request.Cantidad,
                FechaCreacion: DateTime.UtcNow);

            await _publisher.PublicarAsync("pedidos.work", evento);
            ids.Add(evento.Id);
        }

        _logger.LogInformation("{N} mensajes publicados a pedidos.work", request.NumMensajes);

        return Accepted(new { request.NumMensajes, Ids = ids, Mensaje = "Mensajes encolados en pedidos.work" });
    }
}

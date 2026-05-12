using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

// --- CONCEPTO: Work Queues (Fair Dispatch) ---
// Múltiples consumers compiten por mensajes de la misma queue.
// Cada mensaje lo procesa UNO SOLO — opuesto al Fanout que los copia a todos.
//
// La clave es prefetchCount: 1 por consumer:
//   RabbitMQ no envía el siguiente mensaje a un worker hasta que ACKea el anterior.
//   Resultado: el worker más rápido procesa más mensajes (fair dispatch).
//   Sin prefetch sería round-robin ciego: el broker repartiría sin importar si el
//   worker está ocupado o libre.
//
// Aquí usamos 3 consumers en el mismo proceso, cada uno con su propio IChannel.
// En producción sería 3 procesos/pods distintos — el efecto es idéntico.
public class WorkQueueWorker : BackgroundService
{
    private const int Instancias = 3;

    private readonly IConnection _connection;
    private readonly ILogger<WorkQueueWorker> _logger;

    public WorkQueueWorker(IConnection connection, ILogger<WorkQueueWorker> logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        // Declaramos la queue una sola vez al arrancar
        await using var setup = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await setup.QueueDeclareAsync(
            queue: "pedidos.work",
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        _logger.LogInformation("WorkQueueWorker iniciado con {N} instancias en 'pedidos.work'", Instancias);

        await base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Lanzamos N consumers en paralelo, cada uno con su propio IChannel
        // IChannel es liviano — una conexión TCP puede alojar cientos de channels
        var consumers = Enumerable.Range(1, Instancias)
            .Select(i => EjecutarConsumerAsync(i, stoppingToken));

        await Task.WhenAll(consumers);
    }

    private async Task EjecutarConsumerAsync(int id, CancellationToken stoppingToken)
    {
        // Cada consumer tiene su propio channel: son independientes y thread-safe
        await using var channel = await _connection.CreateChannelAsync(cancellationToken: stoppingToken);

        // prefetchCount: 1 → este consumer no recibe el siguiente mensaje
        // hasta que ACKee el actual. Así el trabajo se distribuye por velocidad real.
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (sender, args) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(args.Body.ToArray());
                var pedido = JsonSerializer.Deserialize<PedidoEvento>(json);

                // Delays distintos para demostrar fair dispatch:
                // Worker-1 es el más rápido → procesará más mensajes en el mismo tiempo
                // Worker-2 medio, Worker-3 lento → demuestran cómo el broker los favorece
                var demora = id switch { 1 => 100, 2 => 300, _ => 700 };

                Console.WriteLine($"  [WORK-{id}]  Tomó pedido {pedido?.Producto} | demora: {demora}ms");
                await Task.Delay(demora, stoppingToken);
                Console.WriteLine($"  [WORK-{id}]  Listo ✓ {pedido?.Producto}");

                await channel.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker-{Id} falló procesando mensaje", id);
                await channel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: true);
            }
        };

        await channel.BasicConsumeAsync(queue: "pedidos.work", autoAck: false, consumer: consumer, cancellationToken: stoppingToken);

        try { await Task.Delay(Timeout.Infinite, stoppingToken); }
        catch (OperationCanceledException) { }
        // `await using var channel` lo dispone automáticamente al salir del método
    }
}

using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

public record PedidoEventoDlq(Guid Id, string Cliente, string Producto, int Cantidad, DateTime FechaCreacion, bool ForzarError);

// --- CONCEPTO: Dead Letter Queue ---
// Cuando un mensaje "muere" (NACK requeue:false, TTL expirado, queue llena),
// RabbitMQ lo redirige al exchange configurado en x-dead-letter-exchange,
// con la routing key configurada en x-dead-letter-routing-key.
//
// Flujo de este worker:
//   Mensaje entra a "pedidos.dlq.main"
//     ├── ForzarError: false → procesa OK → BasicAck → mensaje eliminado
//     └── ForzarError: true  → BasicNack requeue:false → RabbitMQ lo mueve a "pedidos.dlq.dead"
public class DlqMainWorker : BackgroundService
{
    private readonly IConnection _connection;
    private readonly ILogger<DlqMainWorker> _logger;
    private IChannel? _channel;

    public DlqMainWorker(IConnection connection, ILogger<DlqMainWorker> logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // Declaramos la DLQ primero para que ya exista cuando lleguen mensajes muertos
        await _channel.QueueDeclareAsync(
            queue: "pedidos.dlq.dead",
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        // Queue principal con argumentos de DLQ.
        // x-dead-letter-exchange: ""               → usa el Default Exchange
        // x-dead-letter-routing-key: "pedidos.dlq.dead" → rutea directo a esa queue
        var args = new Dictionary<string, object?>
        {
            { "x-dead-letter-exchange",    "" },
            { "x-dead-letter-routing-key", "pedidos.dlq.dead" }
        };

        await _channel.QueueDeclareAsync(
            queue: "pedidos.dlq.main",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: args,
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: cancellationToken);

        _logger.LogInformation("DlqMainWorker iniciado. Mensajes fallidos → 'pedidos.dlq.dead'");

        await base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel!);

        consumer.ReceivedAsync += async (sender, args) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(args.Body.ToArray());
                var pedido = JsonSerializer.Deserialize<PedidoEventoDlq>(json);

                if (pedido is null)
                {
                    await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
                    return;
                }

                if (pedido.ForzarError)
                {
                    Console.WriteLine($"  [DLQ-MAIN]  ERROR — Pedido {pedido.Id} rechazado → va a DLQ");
                    // requeue: false → RabbitMQ aplica la política de DLQ configurada en la queue
                    await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
                    return;
                }

                await Task.Delay(100, stoppingToken);
                Console.WriteLine($"  [DLQ-MAIN]  OK — Pedido {pedido.Id} de {pedido.Cliente} procesado");
                await _channel!.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "DlqMainWorker: excepción inesperada.");
                await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
            }
        };

        await _channel!.BasicConsumeAsync(queue: "pedidos.dlq.main", autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("DlqMainWorker detenido.");
        if (_channel is not null)
            await _channel.DisposeAsync();
        await base.StopAsync(cancellationToken);
    }
}

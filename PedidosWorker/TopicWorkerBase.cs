using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

// --- CONCEPTO: Topic Exchange ---
// Rutea mensajes según un routing key con palabras separadas por puntos.
// Wildcards disponibles en los bindings:
//   *  = exactamente una palabra    "pedidos.*"   matchea "pedidos.urgente" pero NO "pedidos.nuevo.urgente"
//   #  = cero o más palabras        "pedidos.#"   matchea "pedidos.urgente" Y "pedidos.nuevo.urgente"
//
// El publisher envía con una routing key concreta ("pedidos.urgente").
// RabbitMQ compara esa clave contra los patrones de cada binding y entrega
// el mensaje solo a las queues cuyo patrón hace match.
//
// Exchange "pedidos.topic" (topic)
//   binding "pedidos.urgente" → AlertasTopicWorker  (exacto, solo urgentes)
//   binding "pedidos.#"       → RegistroTopicWorker (# cubre todo → todos los pedidos)
//   binding "*.urgente"       → MonitorTopicWorker  (* cubre "pedidos" → cualquier sistema urgente)
public abstract class TopicWorkerBase : BackgroundService
{
    private readonly IConnection _connection;
    private readonly ILogger _logger;
    private IChannel? _channel;

    protected abstract string QueueName { get; }
    protected abstract string WorkerName { get; }
    protected abstract string BindingKey { get; }
    protected abstract Task ProcesarAsync(PedidoEvento pedido, string routingKey, CancellationToken ct);

    protected TopicWorkerBase(IConnection connection, ILogger logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        await _channel.ExchangeDeclareAsync(
            exchange: "pedidos.topic",
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await _channel.QueueDeclareAsync(
            queue: QueueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        // El routingKey aquí es el PATRÓN (con * o #), no una clave concreta.
        // RabbitMQ evalúa este patrón contra cada mensaje que llega al exchange.
        await _channel.QueueBindAsync(
            queue: QueueName,
            exchange: "pedidos.topic",
            routingKey: BindingKey,
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: cancellationToken);

        _logger.LogInformation("{Worker} iniciado. Queue '{Queue}' | binding '{Key}'", WorkerName, QueueName, BindingKey);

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
                var pedido = JsonSerializer.Deserialize<PedidoEvento>(json);

                if (pedido is null)
                {
                    await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
                    return;
                }

                // args.RoutingKey tiene la clave CONCRETA con la que se publicó el mensaje.
                // Ej: si se publicó "pedidos.urgente", todos los workers que matchearon
                // reciben el mismo args.RoutingKey = "pedidos.urgente"
                await ProcesarAsync(pedido, args.RoutingKey, stoppingToken);
                await _channel!.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "{Worker} falló procesando mensaje. Reencolando...", WorkerName);
                await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: true);
            }
        };

        await _channel!.BasicConsumeAsync(queue: QueueName, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("{Worker} detenido.", WorkerName);
        if (_channel is not null)
            await _channel.DisposeAsync();
        await base.StopAsync(cancellationToken);
    }
}

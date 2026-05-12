using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

// Clase base para todos los workers que consumen del exchange "pedidos.eventos".
// Cada subclase declara su propia queue y define cómo procesa el mensaje.
//
// --- CONCEPTO: Binding ---
// El binding es la regla que conecta un Exchange con una Queue.
// Exchange "pedidos.eventos" (fanout)
//    └── binding → Queue "pedidos.email"    → EmailWorker
//    └── binding → Queue "pedidos.auditoria" → AuditoriaWorker
//    └── binding → Queue "pedidos.stock"    → StockWorker
public abstract class FanoutWorkerBase : BackgroundService
{
    private readonly IConnection _connection;
    private readonly ILogger _logger;
    private IChannel? _channel;

    protected abstract string QueueName { get; }
    protected abstract string WorkerName { get; }
    protected abstract Task ProcesarAsync(PedidoEvento pedido, CancellationToken ct);

    protected FanoutWorkerBase(IConnection connection, ILogger logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // Declara el exchange fanout (idempotente — si ya existe, no falla)
        await _channel.ExchangeDeclareAsync(
            exchange: "pedidos.eventos",
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        // Cada worker tiene su propia queue durable
        await _channel.QueueDeclareAsync(
            queue: QueueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        // Binding: conecta la queue al exchange fanout
        // routingKey: "" porque fanout lo ignora
        await _channel.QueueBindAsync(
            queue: QueueName,
            exchange: "pedidos.eventos",
            routingKey: "",
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: cancellationToken);

        _logger.LogInformation("{Worker} iniciado. Escuchando queue '{Queue}'", WorkerName, QueueName);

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

                await ProcesarAsync(pedido, stoppingToken);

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

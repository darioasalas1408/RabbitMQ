using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

// Consume mensajes que llegaron a la Dead Letter Queue.
// RabbitMQ agrega automáticamente el header "x-death" a cada mensaje muerto con:
//   - queue:      nombre de la queue de origen
//   - reason:     rejected | expired | maxlen
//   - exchange:   exchange de origen
//   - routing-keys: routing keys originales
//   - count:      cuántas veces murió este mensaje
// Aquí podríamos guardarlos en BD, enviar alertas, o reencolarlos con correcciones.
public class DlqDeadLetterWorker : BackgroundService
{
    private readonly IConnection _connection;
    private readonly ILogger<DlqDeadLetterWorker> _logger;
    private IChannel? _channel;

    public DlqDeadLetterWorker(IConnection connection, ILogger<DlqDeadLetterWorker> logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        // Queue normal, sin argumentos especiales — los mensajes muertos llegan aquí
        // porque DlqMainWorker configuró x-dead-letter-routing-key = "pedidos.dlq.dead"
        await _channel.QueueDeclareAsync(
            queue: "pedidos.dlq.dead",
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: cancellationToken);

        _logger.LogInformation("DlqDeadLetterWorker iniciado. Escuchando 'pedidos.dlq.dead'");

        await base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel!);

        consumer.ReceivedAsync += async (sender, args) =>
        {
            var json = Encoding.UTF8.GetString(args.Body.ToArray());
            var pedido = JsonSerializer.Deserialize<PedidoEventoDlq>(json);

            // x-death es una lista de tablas con metadata del ciclo de vida del mensaje
            var tieneXDeath = args.BasicProperties.Headers?.ContainsKey("x-death") == true;
            var razon = tieneXDeath ? "rejected" : "desconocida";

            Console.WriteLine($"  [DLQ-DEAD]  *** MENSAJE MUERTO ***");
            Console.WriteLine($"              Pedido:     {pedido?.Id}");
            Console.WriteLine($"              Cliente:    {pedido?.Cliente} | Producto: {pedido?.Producto}");
            Console.WriteLine($"              Razón:      {razon} | ForzarError fue: {pedido?.ForzarError}");
            Console.WriteLine($"              Header x-death presente: {tieneXDeath}");

            // En producción: guardar en base de datos, enviar alerta, etc.
            await _channel!.BasicAckAsync(args.DeliveryTag, multiple: false);
        };

        await _channel!.BasicConsumeAsync(queue: "pedidos.dlq.dead", autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("DlqDeadLetterWorker detenido.");
        if (_channel is not null)
            await _channel.DisposeAsync();
        await base.StopAsync(cancellationToken);
    }
}

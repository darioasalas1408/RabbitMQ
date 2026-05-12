using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace PedidosWorker;

public record PedidoEvento(Guid Id, string Cliente, string Producto, int Cantidad, DateTime FechaCreacion);

// --- CONCEPTO: BackgroundService ---
// Un Worker Service es un proceso de larga duración que corre en background.
// ExecuteAsync arranca cuando la app inicia y vive hasta que el host se detiene.
// Perfecto para consumir mensajes de una queue de forma continua.
public class PedidosConsumerWorker : BackgroundService
{
    private readonly IConnection _connection;
    private readonly ILogger<PedidosConsumerWorker> _logger;
    private IChannel? _channel;

    public PedidosConsumerWorker(IConnection connection, ILogger<PedidosConsumerWorker> logger)
    {
        _connection = connection;
        _logger = logger;
    }

    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        // Abrimos el channel y declaramos la queue al arrancar el Worker,
        // no dentro del loop — así no recreamos infraestructura en cada mensaje.
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        await _channel.QueueDeclareAsync(
            queue: "pedidos",
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: cancellationToken);

        _logger.LogInformation("PedidosWorker iniciado. Escuchando queue 'pedidos'...");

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
                    // Mensaje inválido: lo descartamos sin reencolar (requeue: false)
                    await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false);
                    return;
                }

                _logger.LogInformation(
                    "Procesando pedido {Id} | Cliente: {Cliente} | Producto: {Producto} x{Cantidad}",
                    pedido.Id, pedido.Cliente, pedido.Producto, pedido.Cantidad);

                // Aquí iría la lógica real: guardar en DB, llamar otro servicio, etc.
                await Task.Delay(300, stoppingToken);

                _logger.LogInformation("Pedido {Id} procesado OK", pedido.Id);

                // --- CONCEPTO: ACK ---
                // Confirmamos que el mensaje fue procesado. El broker lo elimina de la queue.
                await _channel!.BasicAckAsync(args.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error procesando mensaje. Reencolando...");

                // --- CONCEPTO: NACK con requeue: true ---
                // Si falla el procesamiento, devolvemos el mensaje a la queue
                // para que otro Consumer (o este mismo luego) lo reintente.
                await _channel!.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: true);
            }
        };

        await _channel!.BasicConsumeAsync(
            queue: "pedidos",
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        // Mantenemos el Worker vivo hasta que el host se detenga
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("PedidosWorker detenido.");
        if (_channel is not null)
            await _channel.DisposeAsync();
        await base.StopAsync(cancellationToken);
    }
}

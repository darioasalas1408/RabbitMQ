using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "admin",
    Password = "admin123"
};

await using var connection = await factory.CreateConnectionAsync();
await using var channel = await connection.CreateChannelAsync();

// Declaramos la misma queue que el Producer.
// Si el Consumer arranca antes que el Producer, la queue ya existe.
await channel.QueueDeclareAsync(
    queue: "pedidos",
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

// --- CONCEPTO: Prefetch (QoS) ---
// Le dice al broker: "mandame de a 1 mensaje por vez".
// Sin esto, RabbitMQ enviaría todos los mensajes al Consumer de una,
// aunque no los haya procesado todavía. Importante con múltiples consumers.
await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

Console.WriteLine("Consumer esperando mensajes. Presiona Ctrl+C para salir.");
Console.WriteLine(new string('-', 60));

// --- CONCEPTO: AsyncEventingBasicConsumer ---
// Escucha mensajes de forma asíncrona. Cada mensaje dispara el evento Received.
var consumer = new AsyncEventingBasicConsumer(channel);

consumer.ReceivedAsync += async (sender, args) =>
{
    var body = args.Body.ToArray();
    var mensaje = Encoding.UTF8.GetString(body);

    Console.WriteLine($"[√] Recibido: {mensaje}");

    // Simulamos procesamiento
    await Task.Delay(500);

    // --- CONCEPTO: Acknowledgement (ACK) ---
    // Le confirmamos al broker que el mensaje fue procesado correctamente.
    // Hasta que no se envíe el ACK, RabbitMQ mantiene el mensaje como "Unacked".
    // Si el Consumer muere sin ACKear, el broker re-encola el mensaje.
    await channel.BasicAckAsync(deliveryTag: args.DeliveryTag, multiple: false);

    Console.WriteLine($"[√] Procesado y ACKeado: {mensaje}");
};

// Empezamos a consumir. autoAck: false → manejamos el ACK manualmente.
await channel.BasicConsumeAsync(
    queue: "pedidos",
    autoAck: false,
    consumer: consumer);

// Mantenemos la app viva esperando mensajes
await Task.Delay(Timeout.Infinite);

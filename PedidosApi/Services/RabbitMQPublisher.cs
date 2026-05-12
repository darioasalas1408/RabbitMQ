using RabbitMQ.Client;
using System.Text;
using System.Text.Json;

namespace PedidosApi.Services;

// --- CONCEPTO: Singleton ---
// La IConnection es costosa (abre un socket TCP al broker).
// La registramos como Singleton: una sola instancia por toda la vida de la app.
// Los IChannel son livianos; creamos uno por operación de publish.
public sealed class RabbitMQPublisher : IRabbitMQPublisher, IAsyncDisposable
{
    private readonly IConnection _connection;

    public RabbitMQPublisher(IConnection connection)
    {
        _connection = connection;
    }

    public async Task PublicarAsync<T>(string queue, T mensaje)
    {
        // Channel se crea y destruye por cada publish (liviano y thread-safe así)
        await using var channel = await _connection.CreateChannelAsync();

        await channel.QueueDeclareAsync(
            queue: queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);

        var json = JsonSerializer.Serialize(mensaje);
        var body = Encoding.UTF8.GetBytes(json);

        // --- CONCEPTO: BasicProperties con Persistent ---
        // Marca el mensaje como persistente: si RabbitMQ se reinicia,
        // los mensajes en queues durables sobreviven (se escriben a disco).
        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: "",
            routingKey: queue,
            mandatory: false,
            basicProperties: props,
            body: body);
    }

    // --- CONCEPTO: Fanout Exchange ---
    // A diferencia del Default Exchange que enruta a UNA queue,
    // un Fanout Exchange copia el mensaje a TODAS las queues bindeadas.
    // El routingKey se ignora completamente en fanout.
    public async Task PublicarAExchangeAsync<T>(string exchange, T mensaje)
    {
        await using var channel = await _connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: exchange,
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false,
            arguments: null);

        var json = JsonSerializer.Serialize(mensaje);
        var body = Encoding.UTF8.GetBytes(json);

        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: exchange,
            routingKey: "",   // fanout ignora el routing key
            mandatory: false,
            basicProperties: props,
            body: body);
    }

    // --- CONCEPTO: Topic Exchange ---
    // A diferencia del Fanout, el Topic Exchange usa el routingKey para decidir
    // a qué queues entregar el mensaje.
    //   *  = exactamente una palabra     pedidos.*     → pedidos.urgente ✅  pedidos.nuevo.urgente ❌
    //   #  = cero o más palabras         pedidos.#     → pedidos.urgente ✅  pedidos.nuevo.urgente ✅
    // El publisher solo pone la clave concreta; los patrones viven en los bindings (workers).
    public async Task PublicarATopicExchangeAsync<T>(string exchange, string routingKey, T mensaje)
    {
        await using var channel = await _connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: exchange,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            arguments: null);

        var json = JsonSerializer.Serialize(mensaje);
        var body = Encoding.UTF8.GetBytes(json);

        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: exchange,
            routingKey: routingKey,
            mandatory: false,
            basicProperties: props,
            body: body);
    }

    // Publica usando el Default Exchange (routingKey = nombre de la queue).
    // No declara la queue — asume que ya existe con sus argumentos correctos.
    // Necesario para queues con x-dead-letter-exchange: re-declarar sin esos args
    // causa error 406 PRECONDITION_FAILED en RabbitMQ.
    public async Task PublicarDirectoAsync<T>(string queue, T mensaje)
    {
        await using var channel = await _connection.CreateChannelAsync();

        var json = JsonSerializer.Serialize(mensaje);
        var body = Encoding.UTF8.GetBytes(json);

        var props = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: "",        // Default Exchange
            routingKey: queue,   // Default Exchange rutea directo por nombre de queue
            mandatory: false,
            basicProperties: props,
            body: body);
    }

    public async ValueTask DisposeAsync()
    {
        await _connection.DisposeAsync();
    }
}

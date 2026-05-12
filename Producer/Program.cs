using RabbitMQ.Client;
using System.Text;

// --- CONCEPTO: ConnectionFactory es el punto de entrada para conectarse al broker ---
var factory = new ConnectionFactory
{
    HostName = "localhost",
    Port = 5672,
    UserName = "admin",
    Password = "admin123"
};

// Una conexión TCP al broker. Costosa de crear, se reutiliza.
await using var connection = await factory.CreateConnectionAsync();

// Un canal (channel) es una conexión lógica dentro de la TCP. Liviana y desechable.
await using var channel = await connection.CreateChannelAsync();

// --- CONCEPTO: Queue ---
// Declaramos la queue "pedidos". Si no existe, RabbitMQ la crea.
// durable: true  → sobrevive reinicios del broker
// exclusive: false → puede ser usada por múltiples conexiones
// autoDelete: false → no se borra cuando el último consumer se desconecta
await channel.QueueDeclareAsync(
    queue: "pedidos",
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: null);

Console.WriteLine("Producer listo. Escribe un mensaje y presiona Enter (o 'exit' para salir):");
Console.WriteLine(new string('-', 60));

while (true)
{
    var input = Console.ReadLine();
    if (input?.ToLower() == "exit") break;
    if (string.IsNullOrWhiteSpace(input)) continue;

    var body = Encoding.UTF8.GetBytes(input);

    // --- CONCEPTO: Exchange vacío ("") = Default Exchange ---
    // Cuando usas el exchange por defecto, el mensaje va directo
    // a la queue cuyo nombre coincide con el routingKey.
    await channel.BasicPublishAsync(
        exchange: "",
        routingKey: "pedidos",
        body: body);

    Console.WriteLine($"[x] Enviado: {input}");
}

Console.WriteLine("Producer cerrado.");

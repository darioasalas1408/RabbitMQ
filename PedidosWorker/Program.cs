using RabbitMQ.Client;
using PedidosWorker;

var builder = Host.CreateApplicationBuilder(args);

// IConnection Singleton — igual que en la API
builder.Services.AddSingleton<IConnection>(sp =>
{
    var config = builder.Configuration;
    var factory = new ConnectionFactory
    {
        HostName = config["RabbitMQ:Host"] ?? "localhost",
        Port = int.Parse(config["RabbitMQ:Port"] ?? "5672"),
        UserName = config["RabbitMQ:User"] ?? "admin",
        Password = config["RabbitMQ:Password"] ?? "admin123"
    };
    return factory.CreateConnectionAsync().GetAwaiter().GetResult();
});

builder.Services.AddHostedService<PedidosConsumerWorker>();

// Workers del patrón Pub/Sub (Fanout)
builder.Services.AddHostedService<EmailWorker>();
builder.Services.AddHostedService<AuditoriaWorker>();
builder.Services.AddHostedService<StockWorker>();

// Workers del patrón Topic Exchange
// Cada uno tiene un binding distinto sobre el exchange "pedidos.topic"
builder.Services.AddHostedService<AlertasTopicWorker>();   // binding: pedidos.urgente
builder.Services.AddHostedService<RegistroTopicWorker>();  // binding: pedidos.#
builder.Services.AddHostedService<MonitorTopicWorker>();   // binding: *.urgente

// Workers del patrón Dead Letter Queue
// DlqMainWorker declara "pedidos.dlq.main" con x-dead-letter-* args
// Los mensajes rechazados (NACK requeue:false) van automáticamente a "pedidos.dlq.dead"
builder.Services.AddHostedService<DlqMainWorker>();
builder.Services.AddHostedService<DlqDeadLetterWorker>();

// Worker del patrón Work Queues
// Internamente lanza 3 consumers con distintas velocidades sobre "pedidos.work"
// para demostrar fair dispatch: el más rápido procesa más mensajes
builder.Services.AddHostedService<WorkQueueWorker>();

var host = builder.Build();
host.Run();

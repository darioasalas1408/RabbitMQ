using RabbitMQ.Client;

namespace PedidosWorker;

// Binding exacto "pedidos.urgente"
// Solo recibe mensajes cuya routing key sea exactamente "pedidos.urgente".
// "pedidos.normal" → ❌   "logistica.urgente" → ❌   "pedidos.urgente" → ✅
public class AlertasTopicWorker : TopicWorkerBase
{
    protected override string QueueName  => "pedidos.topic.alertas";
    protected override string WorkerName => "AlertasTopicWorker";
    protected override string BindingKey => "pedidos.urgente";

    public AlertasTopicWorker(IConnection connection, ILogger<AlertasTopicWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, string routingKey, CancellationToken ct)
    {
        await Task.Delay(50, ct);
        Console.WriteLine($"  [ALERTAS]   *** URGENTE *** {pedido.Cliente} quiere {pedido.Producto} x{pedido.Cantidad} (key: {routingKey})");
    }
}

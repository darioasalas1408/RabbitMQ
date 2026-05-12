using RabbitMQ.Client;

namespace PedidosWorker;

// Binding "*.urgente"
// * matchea exactamente UNA palabra → recibe cualquier sistema con prioridad urgente.
// "pedidos.urgente"   → ✅  (* cubre "pedidos")
// "logistica.urgente" → ✅  (* cubre "logistica")
// "pedidos.normal"    → ❌  ("normal" no es "urgente")
// "pedidos.nuevo.urgente" → ❌  (* no puede cubrir dos palabras)
public class MonitorTopicWorker : TopicWorkerBase
{
    protected override string QueueName  => "pedidos.topic.monitor";
    protected override string WorkerName => "MonitorTopicWorker";
    protected override string BindingKey => "*.urgente";

    public MonitorTopicWorker(IConnection connection, ILogger<MonitorTopicWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, string routingKey, CancellationToken ct)
    {
        await Task.Delay(30, ct);
        Console.WriteLine($"  [MONITOR]   Sistema urgente detectado — key: {routingKey} | Pedido: {pedido.Id}");
    }
}

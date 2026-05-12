using RabbitMQ.Client;

namespace PedidosWorker;

// Binding "pedidos.#"
// # matchea cero o más palabras → recibe TODOS los mensajes que empiecen con "pedidos."
// "pedidos.urgente" → ✅   "pedidos.normal" → ✅   "pedidos.nuevo.urgente" → ✅
// "logistica.urgente" → ❌  (no empieza con "pedidos.")
public class RegistroTopicWorker : TopicWorkerBase
{
    protected override string QueueName  => "pedidos.topic.registro";
    protected override string WorkerName => "RegistroTopicWorker";
    protected override string BindingKey => "pedidos.#";

    public RegistroTopicWorker(IConnection connection, ILogger<RegistroTopicWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, string routingKey, CancellationToken ct)
    {
        await Task.Delay(80, ct);
        Console.WriteLine($"  [REGISTRO]  Pedido {pedido.Id} registrado | cliente: {pedido.Cliente} | key: {routingKey}");
    }
}

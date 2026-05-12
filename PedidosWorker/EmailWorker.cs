using RabbitMQ.Client;

namespace PedidosWorker;

public class EmailWorker : FanoutWorkerBase
{
    protected override string QueueName => "pedidos.email";
    protected override string WorkerName => "EmailWorker";

    public EmailWorker(IConnection connection, ILogger<EmailWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, CancellationToken ct)
    {
        // Simula envío de email de confirmación
        await Task.Delay(200, ct);
        Console.WriteLine($"  [EMAIL]     Confirmación enviada a {pedido.Cliente} — Pedido {pedido.Id}");
    }
}

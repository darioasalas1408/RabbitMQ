using RabbitMQ.Client;

namespace PedidosWorker;

public class AuditoriaWorker : FanoutWorkerBase
{
    protected override string QueueName => "pedidos.auditoria";
    protected override string WorkerName => "AuditoriaWorker";

    public AuditoriaWorker(IConnection connection, ILogger<AuditoriaWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, CancellationToken ct)
    {
        // Simula registro en log de auditoría
        await Task.Delay(100, ct);
        Console.WriteLine($"  [AUDITORIA] Registrado — Pedido {pedido.Id} | {pedido.Producto} x{pedido.Cantidad} | {pedido.FechaCreacion:HH:mm:ss}");
    }
}

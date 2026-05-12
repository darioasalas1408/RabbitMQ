using RabbitMQ.Client;

namespace PedidosWorker;

public class StockWorker : FanoutWorkerBase
{
    protected override string QueueName => "pedidos.stock";
    protected override string WorkerName => "StockWorker";

    public StockWorker(IConnection connection, ILogger<StockWorker> logger)
        : base(connection, logger) { }

    protected override async Task ProcesarAsync(PedidoEvento pedido, CancellationToken ct)
    {
        // Simula descuento de stock
        await Task.Delay(300, ct);
        Console.WriteLine($"  [STOCK]     Descontadas {pedido.Cantidad} unidades de '{pedido.Producto}' — Pedido {pedido.Id}");
    }
}

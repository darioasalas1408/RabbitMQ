namespace PedidosApi.Services;

public interface IRabbitMQPublisher
{
    Task PublicarAsync<T>(string queue, T mensaje);
    Task PublicarAExchangeAsync<T>(string exchange, T mensaje);
    Task PublicarATopicExchangeAsync<T>(string exchange, string routingKey, T mensaje);

    // Publica al Default Exchange sin declarar la queue.
    // Usar cuando la queue ya fue declarada por el worker (ej: con args de DLQ).
    // Re-declarar una queue con args distintos causa error 406 en RabbitMQ.
    Task PublicarDirectoAsync<T>(string queue, T mensaje);
}

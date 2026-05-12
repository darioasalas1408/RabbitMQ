namespace PedidosApi.Models;

public record CrearPedidoRequest(string Cliente, string Producto, int Cantidad);

// Prioridad esperada: "urgente", "normal" o "bajo"
// Se convierte en routing key: "pedidos.urgente", "pedidos.normal", "pedidos.bajo"
public record CrearPedidoTopicRequest(string Cliente, string Producto, int Cantidad, string Prioridad);

// ForzarError: true → DlqMainWorker rechaza el mensaje → va a la DLQ
public record CrearPedidoDlqRequest(string Cliente, string Producto, int Cantidad, bool ForzarError);

public record PedidoEvento(Guid Id, string Cliente, string Producto, int Cantidad, DateTime FechaCreacion);

public record PedidoEventoDlq(Guid Id, string Cliente, string Producto, int Cantidad, DateTime FechaCreacion, bool ForzarError);

// NumMensajes: cuántos mensajes publicar de una vez para ver la distribución entre workers
public record CrearRafagaRequest(string Cliente, string Producto, int Cantidad, int NumMensajes);

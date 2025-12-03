using API.Configuration;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using System.Text;

namespace API.Services;

public interface IRabbitMqProducer
{
    Task PublishAsync(string message, CancellationToken cancellationToken = default);
}

public class RabbitMqProducer : IRabbitMqProducer, IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;
    private readonly string _queueName;

    public RabbitMqProducer(IOptions<RabbitMqSettings> options)
    {
        var settings = options.Value;

        _queueName = settings.QueueName;

        var factory = new ConnectionFactory
        {
            HostName = settings.HostName,
            Port     = settings.Port,
            UserName = settings.UserName,
            Password = settings.Password
        };

        // API nova: conexão e canal assíncronos
        _connection = factory.CreateConnectionAsync().GetAwaiter().GetResult();
        _channel    = _connection.CreateChannelAsync().GetAwaiter().GetResult();

        // garante que a fila existe (durable)
        _channel.QueueDeclareAsync(
            queue: _queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null).GetAwaiter().GetResult();
    }

    public async Task PublishAsync(string message, CancellationToken cancellationToken = default)
    {
        var body = Encoding.UTF8.GetBytes(message);

        // v7: não existe mais CreateBasicProperties(); usa BasicProperties direto
        var properties = new BasicProperties
        {
            ContentType  = "text/plain",
            DeliveryMode = DeliveryModes.Persistent // 2 = persistente (equivalente ao Persistent = true)
        };

        await _channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: _queueName,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (_channel is not null)
        {
            await _channel.CloseAsync();
            _channel.Dispose();
        }

        if (_connection is not null)
        {
            await _connection.CloseAsync();
            _connection.Dispose();
        }
    }
}

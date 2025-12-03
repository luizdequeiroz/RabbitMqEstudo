using API.Configuration;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

namespace API.Services;

public class RabbitMqConsumerService : BackgroundService, IRabbitMqConsumer
{
    private readonly RabbitMqSettings _settings;
    private readonly IConnection _connection;
    private readonly IChannel _channel;

    public RabbitMqConsumerService(IOptions<RabbitMqSettings> options)
    {
        _settings = options.Value;

        var factory = new ConnectionFactory
        {
            HostName = _settings.HostName,
            Port = _settings.Port,
            UserName = _settings.UserName,
            Password = _settings.Password
        };

        _connection = factory.CreateConnectionAsync().GetAwaiter().GetResult();
        _channel = _connection.CreateChannelAsync().GetAwaiter().GetResult();

        // garante que a fila existe
        _channel.QueueDeclareAsync(
            queue: _settings.QueueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null).GetAwaiter().GetResult();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumer = new AsyncEventingBasicConsumer(_channel);

        consumer.ReceivedAsync += async (ch, ea) =>
        {
            var body = ea.Body.ToArray();
            var text = Encoding.UTF8.GetString(body);

            Console.WriteLine($"[RabbitMqConsumer] Mensagem recebida: {text}");

            // confirma pro broker que processamos a mensagem
            await _channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        // registra o consumer na fila (modo "push") :contentReference[oaicite:0]{index=0}
        await _channel.BasicConsumeAsync(
            queue: _settings.QueueName,
            autoAck: false,
            consumer: consumer);

        // mantém o serviço vivo até o cancelamento
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await _channel.CloseAsync(cancellationToken: cancellationToken);
        _channel.Dispose();

        await _connection.CloseAsync(cancellationToken: cancellationToken);
        _connection.Dispose();

        await base.StopAsync(cancellationToken);
    }
}

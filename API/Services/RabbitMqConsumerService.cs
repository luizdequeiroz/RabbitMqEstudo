using API.Configuration;
using API.Contracts;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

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
            var json = Encoding.UTF8.GetString(body);

            try
            {
                // tenta desserializar como NewUserMessage
                var userMessage = JsonSerializer.Deserialize<NewUserMessage>(json);

                if (userMessage is not null)
                {
                    Console.WriteLine(
                        $"[Consumer] NewUserMessage => Id={userMessage.Id}, Name={userMessage.Name}, Email={userMessage.Email}");
                }
                else
                {
                    Console.WriteLine($"[Consumer] JSON recebido (não é NewUserMessage): {json}");
                }
            }
            catch (JsonException)
            {
                Console.WriteLine($"[Consumer] JSON inválido: {json}");
            }

            await _channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };

        await _channel.BasicConsumeAsync(
            queue: _settings.QueueName,
            autoAck: false,
            consumer: consumer);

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

using API.Contracts;
using API.Services;
using Microsoft.AspNetCore.Mvc;

namespace API.Controllers;

[ApiController]
[Route("api/[controller]")]
public class MessagesController : ControllerBase
{
    private readonly IRabbitMqProducer _producer;

    public MessagesController(IRabbitMqProducer producer)
    {
        _producer = producer;
    }

    public record SendMessageRequest(string Text);

    [HttpPost]
    public async Task<IActionResult> SendAsync([FromBody] SendMessageRequest request)
    {
        if (string.IsNullOrWhiteSpace(request.Text))
        {
            return BadRequest("Text não pode ser vazio.");
        }

        await _producer.PublishAsync(request);

        return Accepted(new { request.Text });
    }

    [HttpPost("user")]
    public async Task<IActionResult> SendUserAsync([FromBody] NewUserMessage message)
    {
        await _producer.PublishAsync(message);

        return Accepted(message);
    }
}

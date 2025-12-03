using Microsoft.AspNetCore.Mvc;
using API.Services;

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
    public IActionResult Send([FromBody] SendMessageRequest request)
    {
        if (string.IsNullOrWhiteSpace(request.Text))
        {
            return BadRequest("Text não pode ser vazio.");
        }

        _producer.PublishAsync(request.Text);

        return Accepted(new { request.Text });
    }
}

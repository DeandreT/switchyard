using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus;
using static FixtureInputs;

internal static class TopicDeleteControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string empty = $"sdk-delete-empty-{inputs.Selector}";
        string waiting = $"sdk-delete-waiting-{inputs.Selector}";
        string sibling = $"/{waiting}/subscriptions/second";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(5, "/" + empty, "/" + waiting, sibling);
        var admin = loopback.Admin;
        var token = deadline.Token;

        using var hidden = await admin.DeleteTopicAsync(empty, token);
        Require(hidden.Status == 200 && (hidden.ContentStream is null || hidden.ContentStream.ReadByte() == -1),
            "empty topic hide did not return empty 200");
        try
        {
            await admin.GetTopicAsync(empty, token);
            throw new InvalidOperationException("hidden topic remains visible");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
        try
        {
            await admin.DeleteTopicAsync(waiting, token);
            throw new InvalidOperationException("Delete reported success while a child job was pending");
        }
        catch (ServiceBusException error) when (error.IsTransient && error.InnerException is RequestFailedException { Status: 409 }) { }
        var parent = await admin.GetTopicAsync(waiting, token);
        var child = await admin.GetSubscriptionAsync(waiting, "second", token);
        Require(parent.Value.Name == waiting && child.Value.SubscriptionName == "second",
            "a waiting response hid the topic or a live sibling");

        string delete = $"DELETE empty api-version={inputs.ApiVersion}";
        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        Require(loopback.Requests.SequenceEqual(new[] { delete, get, delete, get, get })
            && loopback.Paths.SequenceEqual(new[] { "/" + empty, "/" + empty, "/" + waiting, "/" + waiting, sibling }),
            "pinned topic Delete request shape drift");
        Console.WriteLine("SWITCHYARD_ATOM_TOPIC_DELETE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
            hidden_status = 200, waiting_status = 409, topic_and_sibling_visible = true,
        }));
    }
}

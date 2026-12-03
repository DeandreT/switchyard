using System.Text.Json;
using Azure.Messaging.ServiceBus;
using static FixtureInputs;

internal static class SubscriptionDeleteControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        var topic = $"sdk-sub-delete-{inputs.Selector}";
        const string target = "workers";
        const string sibling = "workers-extra";
        var path = $"/{topic}/subscriptions/{target}";
        var siblingPath = $"/{topic}/subscriptions/{sibling}";
        using var loopback = new DefinitionLoopback(6, path, siblingPath, $"/{topic}");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var admin = loopback.Admin;
        var before = await admin.GetSubscriptionAsync(topic, target, deadline.Token);
        Require(before.Value.SubscriptionName == target, "the target must be live");
        using var hidden = await admin.DeleteSubscriptionAsync(topic, target, deadline.Token);
        Require(hidden.Status == 200 && (hidden.ContentStream is null || hidden.ContentStream.ReadByte() == -1),
            "Delete must acknowledge a hide with an empty HTTP 200");
        try
        {
            await admin.GetSubscriptionAsync(topic, target, deadline.Token);
            throw new InvalidOperationException("the hidden subscription was still visible");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
        try
        {
            await admin.DeleteSubscriptionAsync(topic, target, deadline.Token);
            throw new InvalidOperationException("the next Delete reported a second hide");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
        var untouched = await admin.GetSubscriptionAsync(topic, sibling, deadline.Token);
        Require(untouched.Value.SubscriptionName == sibling && untouched.Value.MaxDeliveryCount == 17,
            "the sibling definition changed");
        var parent = await admin.GetTopicAsync(topic, deadline.Token);
        Require(parent.Value.Name == topic, "the parent topic changed");

        string read = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string delete = $"DELETE empty api-version={inputs.ApiVersion}";
        Require(loopback.Requests.SequenceEqual(new[] { read, delete, read, delete, read, read }),
            "unexpected subscription Delete request sequence");
        Require(loopback.Paths.SequenceEqual(new[] { path, path, path, path, siblingPath, $"/{topic}" }),
            "unexpected subscription Delete path sequence");
        Console.WriteLine("SWITCHYARD_ATOM_SUBSCRIPTION_DELETE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1,
            nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector,
            requests = loopback.Requests,
            paths = loopback.Paths,
            hidden_status = hidden.Status,
        }));
    }
}

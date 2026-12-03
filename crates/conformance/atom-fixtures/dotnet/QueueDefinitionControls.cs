using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class QueueDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string queue = $"sdk-queue-{inputs.Selector}";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(6, "/" + queue);
        var admin = loopback.Admin;

        var options = new CreateQueueOptions(queue)
        {
            LockDuration = TimeSpan.FromMilliseconds(60001),
            DefaultMessageTimeToLive = TimeSpan.FromSeconds(10),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
            MaxDeliveryCount = 14,
            DeadLetteringOnMessageExpiration = false,
        };
        var created = await admin.CreateQueueAsync(options, deadline.Token);
        Require(created.GetRawResponse().Status == 201 && created.Value.Name == queue, "wrong Create response");
        var selected = await admin.GetQueueAsync(queue, deadline.Token);
        Require(selected.Value.LockDuration == options.LockDuration && selected.Value.MaxDeliveryCount == 14
            && selected.Value.DefaultMessageTimeToLive == options.DefaultMessageTimeToLive
            && selected.Value.RequiresDuplicateDetection && !selected.Value.DeadLetteringOnMessageExpiration,
            "unexpected persisted queue definition");
        selected.Value.MaxDeliveryCount = 17;
        selected.Value.DefaultMessageTimeToLive = TimeSpan.MaxValue;
        var updated = await admin.UpdateQueueAsync(selected.Value, deadline.Token);
        var final = await admin.GetQueueAsync(queue, deadline.Token);
        Require(updated.Value.MaxDeliveryCount == 17 && final.Value.MaxDeliveryCount == 17
            && final.Value.DefaultMessageTimeToLive == TimeSpan.MaxValue, "incorrect Update or TTL clear");

        try
        {
            await admin.CreateQueueAsync(options, deadline.Token);
            throw new InvalidOperationException("duplicate create was accepted");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
        try
        {
            await admin.GetQueueRuntimePropertiesAsync(queue, deadline.Token);
            throw new InvalidOperationException("runtime data was fabricated");
        }
        catch (ArgumentException) { }
        Require(loopback.Requests.SequenceEqual(new[]
        {
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT replace api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=True",
        }), "pinned request method/profile/condition drift");
        Console.WriteLine("SWITCHYARD_ATOM_QUEUE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, profile = final.Value.Name,
        }));
    }

}

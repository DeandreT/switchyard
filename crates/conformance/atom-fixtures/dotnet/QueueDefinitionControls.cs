using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class QueueDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs, bool delete)
    {
        string queue = $"sdk-queue-{inputs.Selector}";
        const string collection = "/$Resources/queues";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(delete ? 9 : 8, "/" + queue, collection);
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
        var expected = new List<string>
        {
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT replace api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=True",
        };
        if (delete)
        {
            using var hidden = await admin.DeleteQueueAsync(queue, deadline.Token);
            Require(hidden.Status == 200 && (hidden.ContentStream is null || hidden.ContentStream.ReadByte() == -1),
                "Delete did not acknowledge the hide with an empty 200");
            try
            {
                await admin.GetQueueAsync(queue, deadline.Token);
                throw new InvalidOperationException("the hidden queue was still visible");
            }
            catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
            try
            {
                await admin.DeleteQueueAsync(queue, deadline.Token);
                throw new InvalidOperationException("Delete reported a second hide");
            }
            catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
            expected.Add($"DELETE empty api-version={inputs.ApiVersion}");
            expected.Add($"GET read api-version={inputs.ApiVersion}&enrich=False");
            expected.Add($"DELETE empty api-version={inputs.ApiVersion}");
        }
        else
        {
            await DefinitionLoopback.RequireBadRequest(() =>
                DefinitionLoopback.ReadFirstPage(admin.GetQueuesAsync(deadline.Token)));
            await DefinitionLoopback.RequireBadRequest(() =>
                DefinitionLoopback.ReadFirstPage(admin.GetQueuesRuntimePropertiesAsync(deadline.Token)));
            string page = $"GET read api-version={inputs.ApiVersion}&enrich=False&$skip=0&$top=100";
            expected.AddRange(new[] { page, page });
            Require(loopback.Paths.SequenceEqual(Enumerable.Repeat("/" + queue, 6)
                .Concat(new[] { collection.ToLowerInvariant(), collection.ToLowerInvariant() }))
                && loopback.Statuses.SequenceEqual(new[] { 201, 200, 200, 200, 409, 400, 400, 400 }),
                "pinned queue path or status drift");
        }
        Require(loopback.Requests.SequenceEqual(expected), "pinned request method/profile/condition drift");
        Console.WriteLine("SWITCHYARD_ATOM_QUEUE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, profile = final.Value.Name, delete,
        }));
    }
}

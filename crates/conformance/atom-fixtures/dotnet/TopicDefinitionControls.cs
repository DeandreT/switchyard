using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class TopicDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"sdk-topic-{inputs.Selector}";
        string seeded = $"sdk-propagation-{inputs.Selector}";
        string child = $"/{seeded}/subscriptions/first";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(10, "/" + topic, "/" + seeded, child);
        var admin = loopback.Admin;
        var token = deadline.Token;
        var options = new CreateTopicOptions(topic)
        {
            DefaultMessageTimeToLive = TimeSpan.FromSeconds(10),
            MaxMessageSizeInKilobytes = 128,
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
        };
        var created = await admin.CreateTopicAsync(options, token);
        Require(created.GetRawResponse().Status == 201 && created.Value.Name == topic, "wrong topic Create response");
        var selected = await admin.GetTopicAsync(topic, token);
        Require(selected.Value.DefaultMessageTimeToLive == options.DefaultMessageTimeToLive
            && selected.Value.MaxMessageSizeInKilobytes == 128 && selected.Value.RequiresDuplicateDetection
            && selected.Value.DuplicateDetectionHistoryTimeWindow == options.DuplicateDetectionHistoryTimeWindow,
            "unexpected stored topic profile");
        selected.Value.MaxMessageSizeInKilobytes = 64;
        selected.Value.DefaultMessageTimeToLive = TimeSpan.MaxValue;
        var updated = await admin.UpdateTopicAsync(selected.Value, token);
        var reopened = await admin.GetTopicAsync(topic, token);
        Require(updated.Value.MaxMessageSizeInKilobytes == 64 && reopened.Value.MaxMessageSizeInKilobytes == 64
            && reopened.Value.DefaultMessageTimeToLive == TimeSpan.MaxValue
            && reopened.Value.DuplicateDetectionHistoryTimeWindow == options.DuplicateDetectionHistoryTimeWindow,
            "incorrect topic Update or TTL clear");

        var existing = (await admin.GetTopicAsync(seeded, token)).Value;
        existing.SupportOrdering = true;
        existing.MaxMessageSizeInKilobytes = 32;
        try
        {
            await admin.UpdateTopicAsync(existing, token);
            throw new InvalidOperationException("unsupported topic ordering was accepted");
        }
        catch (ArgumentException) { }
        existing = (await admin.GetTopicAsync(seeded, token)).Value;
        Require(existing.MaxMessageSizeInKilobytes == 256
            && existing.DefaultMessageTimeToLive == TimeSpan.MaxValue, "refused topic update changed its profile");
        existing.MaxMessageSizeInKilobytes = 32;
        existing.DefaultMessageTimeToLive = TimeSpan.FromSeconds(10);
        var propagated = await admin.UpdateTopicAsync(existing, token);
        Require(propagated.Value.MaxMessageSizeInKilobytes == 32
            && propagated.Value.DefaultMessageTimeToLive == TimeSpan.FromSeconds(10), "topic parent update not applied");
        var first = (await admin.GetSubscriptionAsync(seeded, "first", token)).Value;
        Require(first.DefaultMessageTimeToLive == TimeSpan.FromSeconds(42) && first.MaxDeliveryCount == 23,
            "topic update changed independent subscription settings");
        try
        {
            await admin.GetTopicRuntimePropertiesAsync(topic, token);
            throw new InvalidOperationException("runtime data was fabricated");
        }
        catch (ArgumentException) { }

        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string put = $"PUT replace api-version={inputs.ApiVersion}";
        Require(loopback.Requests.SequenceEqual(new[]
        {
            $"PUT start api-version={inputs.ApiVersion}", get, put, get,
            get, put, get, put, get, $"GET read api-version={inputs.ApiVersion}&enrich=True",
        }) && loopback.Paths.SequenceEqual(new[]
        {
            "/" + topic, "/" + topic, "/" + topic, "/" + topic, "/" + seeded,
            "/" + seeded, "/" + seeded, "/" + seeded, child, "/" + topic,
        }), "pinned topic request method/path/profile/condition drift");
        Console.WriteLine("SWITCHYARD_ATOM_TOPIC_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
        }));
    }
}

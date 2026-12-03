using System.Text.Json;
using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class FiniteTopicDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"finite-topic-{inputs.Selector}";
        const string collection = "/$Resources/topics";
        const long limit = 2048;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(9, "/" + topic, collection);
        var admin = loopback.Admin;
        var token = deadline.Token;

        var unsupported = new CreateTopicOptions(topic)
        {
            MaxSizeInMegabytes = 1024,
            MaxMessageSizeInKilobytes = 128,
        };
        await Refusal(() => admin.CreateTopicAsync(unsupported, token), 501);
        unsupported.MaxSizeInMegabytes = limit;
        var created = await admin.CreateTopicAsync(unsupported, token);
        Require(created.GetRawResponse().Status == 201 && created.Value.Name == topic
            && created.Value.MaxSizeInMegabytes == limit, "wrong finite Create response");

        var selected = (await admin.GetTopicAsync(topic, token)).Value;
        Require(selected.MaxSizeInMegabytes == limit && selected.MaxMessageSizeInKilobytes == 128,
            "finite Get did not round-trip configured bytes");
        long getLimit = selected.MaxSizeInMegabytes;
        selected.MaxSizeInMegabytes = 1024;
        selected.MaxMessageSizeInKilobytes = 64;
        await Refusal(() => admin.UpdateTopicAsync(selected, token), 501);
        var unchanged = (await admin.GetTopicAsync(topic, token)).Value;
        Require(unchanged.MaxSizeInMegabytes == limit && unchanged.MaxMessageSizeInKilobytes == 128,
            "refused resize changed the finite profile");

        unchanged.MaxMessageSizeInKilobytes = 64;
        unchanged.DefaultMessageTimeToLive = TimeSpan.FromSeconds(20);
        var updated = (await admin.UpdateTopicAsync(unchanged, token)).Value;
        Require(updated.MaxSizeInMegabytes == limit && updated.MaxMessageSizeInKilobytes == 64
            && updated.DefaultMessageTimeToLive == TimeSpan.FromSeconds(20), "wrong finite Update response");

        await Refusal(async () =>
        {
            await foreach (var entry in admin.GetTopicsAsync(token))
                throw new InvalidOperationException($"unmarked definition topic returned: {entry.Name}");
        }, 400);
        await Refusal(async () =>
        {
            await foreach (var entry in admin.GetTopicsRuntimePropertiesAsync(token))
                throw new InvalidOperationException($"unsupported runtime topic returned: {entry.Name}");
        }, 400);
        await Refusal(() => admin.GetTopicRuntimePropertiesAsync(topic, token), 400);

        // Use a separate SDK client dedicated to the definition collection.
        using var definitions = new DefinitionLoopback(1, false, new DefinitionOnlyPolicy(), collection);
        var listed = new List<TopicProperties>();
        await foreach (var entry in definitions.Admin.GetTopicsAsync(token))
            listed.Add(entry);
        Require(listed.Count == 1 && listed[0].Name == topic
            && listed[0].MaxSizeInMegabytes == limit && listed[0].MaxMessageSizeInKilobytes == 64,
            "finite definition collection lost the configured capacity");

        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string put = $"PUT replace api-version={inputs.ApiVersion}";
        string start = $"PUT start api-version={inputs.ApiVersion}";
        string unmarked = $"GET read api-version={inputs.ApiVersion}&enrich=False&$skip=0&$top=100";
        string[] requests = loopback.Requests.Concat(definitions.Requests).ToArray();
        string[] paths = loopback.Paths.Concat(definitions.Paths).ToArray();
        int[] statuses = loopback.Statuses.Concat(definitions.Statuses).ToArray();
        Require(requests.SequenceEqual(new[]
        {
            start, start, get, put, get, put, unmarked, unmarked,
            $"GET read api-version={inputs.ApiVersion}&enrich=True", unmarked + "&definition-only=true",
        }) && statuses.SequenceEqual(new[] { 501, 201, 200, 501, 200, 200, 400, 400, 400, 200 })
            && paths.SequenceEqual(Enumerable.Repeat("/" + topic, 6)
                .Concat(new[] { "/$resources/topics", "/$resources/topics", "/" + topic, "/$resources/topics" })),
            "pinned finite topic definition request or status drift");
        Console.WriteLine("SWITCHYARD_ATOM_FINITE_TOPIC_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests, paths, statuses,
            create_mib = created.Value.MaxSizeInMegabytes, get_mib = getLimit,
            update_mib = updated.MaxSizeInMegabytes, list_mib = listed.Single().MaxSizeInMegabytes,
            updated_message_kib = updated.MaxMessageSizeInKilobytes,
            updated_ttl_ms = updated.DefaultMessageTimeToLive.TotalMilliseconds,
        }));
    }

    private static async Task Refusal(Func<Task> operation, int status)
    {
        try
        {
            await operation();
            throw new InvalidOperationException("unsupported finite topic request succeeded");
        }
        catch (ServiceBusException error) when (error.InnerException is RequestFailedException response && response.Status == status) { }
        catch (RequestFailedException error) when (status != 501 && error.Status == status) { }
        // The actual wire status is also asserted in the transport trace.
        catch (ArgumentException) when (status == 400) { }
    }

    private sealed class DefinitionOnlyPolicy : HttpPipelineSynchronousPolicy
    {
        public override void OnSendingRequest(HttpMessage message)
        {
            var request = message.Request;
            if (request.Method == RequestMethod.Get
                && request.Uri.ToUri().AbsolutePath.Equals("/$Resources/topics", StringComparison.OrdinalIgnoreCase))
            {
                request.Uri.AppendQuery("definition-only", "true");
            }
        }
    }
}

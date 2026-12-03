using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class FiniteTopicDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"finite-topic-{inputs.Selector}";
        const long limit = 2048;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(8, "/" + topic, "/$Resources/topics");
        var admin = loopback.Admin;
        var token = deadline.Token;

        var unsupported = new CreateTopicOptions(topic)
        {
            MaxSizeInMegabytes = 1024,
            MaxMessageSizeInKilobytes = 128,
        };
        await Refusal(() => admin.CreateTopicAsync(unsupported, token));
        unsupported.MaxSizeInMegabytes = limit;
        var created = await admin.CreateTopicAsync(unsupported, token);
        Require(created.GetRawResponse().Status == 201 && created.Value.Name == topic
            && created.Value.MaxSizeInMegabytes == limit, "wrong finite Create response");

        var selected = (await admin.GetTopicAsync(topic, token)).Value;
        Require(selected.MaxSizeInMegabytes == limit && selected.MaxMessageSizeInKilobytes == 128,
            "finite Get did not round-trip configured bytes");
        selected.MaxSizeInMegabytes = 1024;
        selected.MaxMessageSizeInKilobytes = 64;
        await Refusal(() => admin.UpdateTopicAsync(selected, token));
        var unchanged = (await admin.GetTopicAsync(topic, token)).Value;
        Require(unchanged.MaxSizeInMegabytes == limit && unchanged.MaxMessageSizeInKilobytes == 128,
            "refused resize changed the finite profile");

        unchanged.MaxMessageSizeInKilobytes = 64;
        unchanged.DefaultMessageTimeToLive = TimeSpan.FromSeconds(20);
        var updated = (await admin.UpdateTopicAsync(unchanged, token)).Value;
        Require(updated.MaxSizeInMegabytes == limit && updated.MaxMessageSizeInKilobytes == 64
            && updated.DefaultMessageTimeToLive == TimeSpan.FromSeconds(20), "wrong finite Update response");

        var listed = new List<TopicProperties>();
        await foreach (var entry in admin.GetTopicsAsync(token))
            listed.Add(entry);
        Require(listed.Count == 1 && listed[0].Name == topic
            && listed[0].MaxSizeInMegabytes == limit && listed[0].MaxMessageSizeInKilobytes == 64,
            "finite definition collection lost the configured capacity");
        await Refusal(() => admin.GetTopicRuntimePropertiesAsync(topic, token));

        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string put = $"PUT replace api-version={inputs.ApiVersion}";
        string start = $"PUT start api-version={inputs.ApiVersion}";
        Require(loopback.Requests.SequenceEqual(new[]
        {
            start, start, get, put, get, put,
            $"GET read api-version={inputs.ApiVersion}&enrich=False&$skip=0&$top=100",
            $"GET read api-version={inputs.ApiVersion}&enrich=True",
        }), "pinned finite topic definition request drift");
        Console.WriteLine("SWITCHYARD_ATOM_FINITE_TOPIC_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, max_size_mib = limit, requests = loopback.Requests,
        }));
    }

    private static async Task Refusal<T>(Func<Task<Response<T>>> operation)
    {
        try
        {
            await operation();
            throw new InvalidOperationException("unsupported finite topic request succeeded");
        }
        catch (RequestFailedException error) when (error.Status is 400 or 501) { }
        catch (ArgumentException) { }
    }
}

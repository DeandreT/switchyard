using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class SubscriptionDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"sdk-subscriptions-{inputs.Selector}";
        const string name = "selected";
        string path = $"/{topic}/subscriptions/{name}";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(7, path);
        var admin = loopback.Admin;
        var token = deadline.Token;
        var options = new CreateSubscriptionOptions(topic, name)
        {
            LockDuration = TimeSpan.FromMilliseconds(60001),
            DefaultMessageTimeToLive = TimeSpan.FromSeconds(10),
            RequiresSession = true,
            MaxDeliveryCount = 14,
            DeadLetteringOnMessageExpiration = false,
            EnableDeadLetteringOnFilterEvaluationExceptions = true,
        };
        try
        {
            await admin.CreateSubscriptionAsync(options, new CreateRuleOptions("$Default", new FalseRuleFilter()), token);
            throw new InvalidOperationException("a custom default rule was accepted");
        }
        catch (ArgumentException) { }
        var created = await admin.CreateSubscriptionAsync(options, token);
        Require(created.GetRawResponse().Status == 201 && created.Value.SubscriptionName == name,
            "wrong subscription Create response");
        var selected = (await admin.GetSubscriptionAsync(topic, name, token)).Value;
        Require(selected.TopicName == topic && selected.SubscriptionName == name
            && selected.LockDuration == options.LockDuration && selected.MaxDeliveryCount == 14
            && selected.DefaultMessageTimeToLive == options.DefaultMessageTimeToLive
            && selected.RequiresSession && !selected.DeadLetteringOnMessageExpiration
            && selected.EnableDeadLetteringOnFilterEvaluationExceptions, "wrong stored subscription profile");
        selected.MaxDeliveryCount = 17;
        selected.RequiresSession = false;
        try
        {
            await admin.UpdateSubscriptionAsync(selected, token);
            throw new InvalidOperationException("Update changed the creation-only session mode");
        }
        catch (ArgumentException) { }
        selected = (await admin.GetSubscriptionAsync(topic, name, token)).Value;
        Require(selected.MaxDeliveryCount == 14 && selected.RequiresSession, "refused Update changed the profile");
        selected.MaxDeliveryCount = 17;
        selected.DefaultMessageTimeToLive = TimeSpan.MaxValue;
        selected.EnableDeadLetteringOnFilterEvaluationExceptions = false;
        var updated = await admin.UpdateSubscriptionAsync(selected, token);
        var final = (await admin.GetSubscriptionAsync(topic, name, token)).Value;
        Require(updated.Value.MaxDeliveryCount == 17 && final.MaxDeliveryCount == 17
            && final.DefaultMessageTimeToLive == TimeSpan.MaxValue && final.RequiresSession
            && !final.EnableDeadLetteringOnFilterEvaluationExceptions, "incorrect Update or TTL clear");
        string create = $"PUT start api-version={inputs.ApiVersion}";
        string read = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string update = $"PUT replace api-version={inputs.ApiVersion}";
        Require(loopback.Requests.SequenceEqual(new[] { create, create, read, update, read, update, read })
            && loopback.Paths.All(actual => actual == path), "pinned subscription request shape drift");
        Console.WriteLine("SWITCHYARD_ATOM_SUBSCRIPTION_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
        }));
    }
}

using System.Text.Json;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class SubscriptionDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"sdk-subscriptions-{inputs.Selector}";
        const string name = "selected";
        const string filteredName = "filtered";
        string collection = $"/{topic}/subscriptions";
        string path = $"{collection}/{name}";
        string filteredPath = $"{collection}/{filteredName}";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(13, path, filteredPath, collection);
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
            throw new InvalidOperationException("a FalseFilter default rule was accepted");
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

        await DefinitionLoopback.RequireBadRequest(() => admin.GetSubscriptionRuntimePropertiesAsync(topic, name, token));
        await DefinitionLoopback.RequireBadRequest(() =>
            DefinitionLoopback.ReadFirstPage(admin.GetSubscriptionsAsync(topic, token)));
        await DefinitionLoopback.RequireBadRequest(() =>
            DefinitionLoopback.ReadFirstPage(admin.GetSubscriptionsRuntimePropertiesAsync(topic, token)));

        var filtered = new CreateSubscriptionOptions(topic, filteredName);
        await DefinitionLoopback.RequireBadRequest(() =>
            admin.CreateSubscriptionAsync(filtered, new CreateRuleOptions("$Default", new SqlRuleFilter("user.region =")), token));
        Require(!(await admin.SubscriptionExistsAsync(topic, filteredName, token)).Value,
            "invalid initial SQL left a subscription");
        var sqlCreated = await admin.CreateSubscriptionAsync(
            filtered, new CreateRuleOptions("$Default", new SqlRuleFilter("user.region = 'west'")), token);
        Require(sqlCreated.GetRawResponse().Status == 201 && sqlCreated.Value.SubscriptionName == filteredName,
            "wrong filtered subscription Create response");

        string create = $"PUT start api-version={inputs.ApiVersion}";
        string read = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        string update = $"PUT replace api-version={inputs.ApiVersion}";
        string page = read + "&$skip=0&$top=100";
        Require(loopback.Requests.SequenceEqual(new[]
        {
            create, create, read, update, read, update, read,
            $"GET read api-version={inputs.ApiVersion}&enrich=True", page, page, create, read, create,
        }) && loopback.Paths.SequenceEqual(Enumerable.Repeat(path, 8)
            .Concat(new[] { collection, collection, filteredPath, filteredPath, filteredPath }))
            && loopback.Statuses.SequenceEqual(new[] { 400, 201, 200, 400, 200, 200, 200, 400, 400, 400, 400, 404, 201 }),
            "pinned subscription request shape or status drift");
        Console.WriteLine("SWITCHYARD_ATOM_SUBSCRIPTION_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
        }));
    }
}

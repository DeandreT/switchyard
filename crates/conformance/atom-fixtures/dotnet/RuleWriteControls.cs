using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class RuleWriteControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string topic = $"sdk-rule-writes-{inputs.Selector}";
        const string subscription = "workers";
        const string sql = "Z-Selected";
        const string defaultRule = "$Default";
        const string correlationRule = "correlation";
        const string falseRule = "false-rule";
        string catalog = $"/{topic}/subscriptions/{subscription}/rules";
        string updateTopic = $"sdk-rule-update-{inputs.Selector}";
        const string filtered = "filtered";
        string filteredPath = $"/{updateTopic}/subscriptions/{filtered}";
        string updatedRulePath = filteredPath + "/rules/$default";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(24, catalog, catalog + "/" + defaultRule,
            catalog + "/" + sql, catalog + "/" + correlationRule, catalog + "/" + falseRule,
            catalog + "/bad-sql", catalog + "/bad-action", catalog + "/parameterized",
            filteredPath, updatedRulePath);
        var admin = loopback.Admin;
        var token = deadline.Token;
        var statuses = new List<int>();

        async Task<RuleProperties> Create(CreateRuleOptions options)
        {
            var response = await admin.CreateRuleAsync(topic, subscription, options, token);
            statuses.Add(response.GetRawResponse().Status);
            Require(response.GetRawResponse().Status == 201, "rule Create did not return 201");
            return response.Value;
        }

        async Task<RuleProperties> Get(string name)
        {
            var response = await admin.GetRuleAsync(topic, subscription, name, token);
            statuses.Add(response.GetRawResponse().Status);
            Require(response.GetRawResponse().Status == 200, "rule Get did not return 200");
            return response.Value;
        }

        async Task Delete(string name)
        {
            using var response = await admin.DeleteRuleAsync(topic, subscription, name, token);
            statuses.Add(response.Status);
            Require(response.Status == 200 && (response.ContentStream is null || response.ContentStream.ReadByte() == -1),
                "rule Delete did not return an empty 200");
        }

        async Task<RuleProperties[]> List()
        {
            await using var pages = admin.GetRulesAsync(topic, subscription, token).AsPages().GetAsyncEnumerator(token);
            Require(await pages.MoveNextAsync(), "rule List yielded no page");
            var page = pages.Current;
            statuses.Add(page.GetRawResponse().Status);
            Require(page.GetRawResponse().Status == 200 && page.ContinuationToken is null
                && !await pages.MoveNextAsync(), "unexpected rule List continuation");
            return page.Values.ToArray();
        }

        var originalDefault = await Get(defaultRule);
        Require(originalDefault.Filter is TrueRuleFilter, "stored default rule missing");
        const string expression = "score < 7";
        const string action = "SET user.tag = 'a&b'";
        var sqlOptions = new CreateRuleOptions(sql, new SqlRuleFilter(expression)) { Action = new SqlRuleAction(action) };
        CheckSql(await Create(sqlOptions), sql, expression, action);
        statuses.Add(await Refused(
            () => admin.CreateRuleAsync(topic, subscription, new CreateRuleOptions(sql, new FalseRuleFilter()), token),
            409, ServiceBusFailureReason.MessagingEntityAlreadyExists));
        CheckSql(await Get(sql), sql, expression, action);

        statuses.Add(await Refused(
            () => admin.CreateRuleAsync(topic, subscription,
                new CreateRuleOptions("bad-sql", new SqlRuleFilter("score IN (SELECT score FROM records)")), token), 400));
        statuses.Add(await Refused(
            () => admin.CreateRuleAsync(topic, subscription,
                new CreateRuleOptions("bad-action", new TrueRuleFilter()) { Action = new SqlRuleAction("SET sys.Subject = 'no'") }, token), 400));
        var parameterized = new SqlRuleFilter("score = @score");
        parameterized.Parameters.Add("score", 7);
        statuses.Add(await Refused(
            () => admin.CreateRuleAsync(topic, subscription, new CreateRuleOptions("parameterized", parameterized), token), 501));

        var correlation = new CorrelationRuleFilter { Subject = "route<&>" };
        correlation.ApplicationProperties.Add("int", 7);
        correlation.ApplicationProperties.Add("long", 7L);
        correlation.ApplicationProperties.Add("space", " \t");
        foreach (string key in new[] { "a", "b", "c", "d", "e" })
            correlation.ApplicationProperties.Add(key, key);
        CheckCorrelation(await Create(new CreateRuleOptions(correlationRule, correlation)));
        Require((await Create(new CreateRuleOptions(falseRule, new FalseRuleFilter()))).Filter is FalseRuleFilter,
            "FalseFilter Create reply was not typed");
        var before = await List();
        Require(before.Select(rule => rule.Name).SequenceEqual(new[] { defaultRule, correlationRule, falseRule, sql }),
            "a refusal mutated the catalog or a Create was not stored");
        CheckSql(before[3], sql, expression, action);
        CheckCorrelation(before[1]);

        await Delete(sql);
        statuses.Add(await Refused(() => admin.DeleteRuleAsync(topic, subscription, sql, token),
            404, ServiceBusFailureReason.MessagingEntityNotFound));
        await Delete(defaultRule);
        statuses.Add(await Refused(() => admin.GetRuleAsync(topic, subscription, defaultRule, token),
            404, ServiceBusFailureReason.MessagingEntityNotFound));
        originalDefault.Filter = new SqlRuleFilter("user.region = 'east'");
        statuses.Add(await Refused(() => admin.UpdateRuleAsync(topic, subscription, originalDefault, token),
            404, ServiceBusFailureReason.MessagingEntityNotFound));
        Require((await Create(new CreateRuleOptions(defaultRule, new TrueRuleFilter()))).Filter is TrueRuleFilter,
            "default rule recreation did not return match-all");
        var after = await List();
        Require(after.Select(rule => rule.Name).SequenceEqual(new[] { defaultRule, correlationRule, falseRule })
            && after[0].Filter is TrueRuleFilter && after[2].Filter is FalseRuleFilter,
            "Delete or recreation altered unrelated rules");
        CheckCorrelation(after[1]);

        const string west = "user.region = 'west'";
        const string east = "user.region = 'east'";
        statuses.Add((await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(updateTopic, filtered),
            new CreateRuleOptions(defaultRule, new SqlRuleFilter(west)), token)).GetRawResponse().Status);
        async Task<RuleProperties> ReadFiltered()
        {
            var result = await admin.GetRuleAsync(updateTopic, filtered, defaultRule, token);
            statuses.Add(result.GetRawResponse().Status);
            return result.Value;
        }
        var original = await ReadFiltered();
        CheckDefaultSql(original, west);
        statuses.Add(await Refused(() => admin.CreateRuleAsync(updateTopic, filtered,
            new CreateRuleOptions(defaultRule, new SqlRuleFilter(east)), token),
            409, ServiceBusFailureReason.MessagingEntityAlreadyExists));
        original.Filter = new SqlRuleFilter("user.region =");
        statuses.Add(await Refused(() => admin.UpdateRuleAsync(updateTopic, filtered, original, token), 400));
        var unchanged = await ReadFiltered();
        CheckDefaultSql(unchanged, west);
        unchanged.Filter = new SqlRuleFilter(east);
        var replaced = await admin.UpdateRuleAsync(updateTopic, filtered, unchanged, token);
        statuses.Add(replaced.GetRawResponse().Status);
        CheckDefaultSql(replaced.Value, east);
        var readback = await ReadFiltered();
        CheckDefaultSql(readback, east);

        string query = $"api-version={inputs.ApiVersion}";
        string get = $"GET read {query}&enrich=False";
        string put = $"PUT start {query}";
        string replace = $"PUT replace {query}";
        string delete = $"DELETE empty {query}";
        string pageGet = get + "&$skip=0&$top=100";
        Require(loopback.Requests.SequenceEqual(new[] { get, put, put, get, put, put, put, put, put,
                pageGet, delete, delete, delete, get, replace, put, pageGet,
                put, get, put, replace, get, replace, get })
            && loopback.Paths.SequenceEqual(new[] {
                catalog + "/$default", catalog + "/z-selected", catalog + "/z-selected", catalog + "/z-selected",
                catalog + "/bad-sql", catalog + "/bad-action", catalog + "/parameterized",
                catalog + "/correlation", catalog + "/false-rule", catalog, catalog + "/z-selected",
                catalog + "/z-selected", catalog + "/$default", catalog + "/$default",
                catalog + "/$default", catalog + "/$default", catalog,
            }.Concat(new[] { filteredPath }.Concat(Enumerable.Repeat(updatedRulePath, 6)))),
            "unexpected rule Create/Update/Delete wire transcript");
        Console.WriteLine("SWITCHYARD_ATOM_RULE_WRITE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths, statuses,
            final_rules = after.Select(rule => rule.Name).ToArray(),
        }));
    }

    private static void CheckDefaultSql(RuleProperties rule, string expression)
    {
        Require(rule.Name == "$Default" && rule.Filter is SqlRuleFilter sql
            && sql.SqlExpression == expression && sql.Parameters.Count == 0 && rule.Action is null,
            "default rule was not the requested actionless SQL predicate");
    }

    private static void CheckSql(RuleProperties rule, string name, string expression, string action)
    {
        Require(rule.Name == name && rule.Filter is SqlRuleFilter sql && sql.SqlExpression == expression
            && rule.Action is SqlRuleAction update && update.SqlExpression == action, "rule lost its SQL filter or action");
    }

    private static void CheckCorrelation(RuleProperties rule)
    {
        Require(rule.Filter is CorrelationRuleFilter correlation && correlation.Subject == "route<&>"
            && correlation.ApplicationProperties.Count == 8
            && new[] { "a", "b", "c", "d", "e" }.All(key => Equals(correlation.ApplicationProperties[key], key))
            && correlation.ApplicationProperties["int"] is int i && i == 7
            && correlation.ApplicationProperties["long"] is long l && l == 7
            && correlation.ApplicationProperties["space"] is string s && s == " \t",
            "rule lost typed correlation values");
    }

    private static async Task<int> Refused(Func<Task> operation, int status, ServiceBusFailureReason? reason = null)
    {
        try
        {
            await operation();
        }
        catch (ServiceBusException error) when ((reason is null || error.Reason == reason)
            && error.InnerException is RequestFailedException failure && failure.Status == status)
        {
            return failure.Status;
        }
        catch (ArgumentException error) when (status == 400
            && error.InnerException is RequestFailedException failure && failure.Status == status)
        {
            return failure.Status;
        }
        throw new InvalidOperationException($"rule request unexpectedly succeeded (expected {status})");
    }
}

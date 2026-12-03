using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class RuleReadControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        const string topic = "orders";
        const string subscription = "workers";
        const string catalog = "/orders/subscriptions/workers/rules";
        const string selected = "Z-Selected";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var loopback = new DefinitionLoopback(5, catalog, catalog + "/$Default",
            catalog + "/" + selected, catalog + "/missing");
        var admin = loopback.Admin;
        var token = deadline.Token;
        var matchAll = await admin.GetRuleAsync(topic, subscription, "$Default", token);
        Require(matchAll.GetRawResponse().Status == 200 && matchAll.Value.Name == "$Default"
            && matchAll.Value.Filter is TrueRuleFilter && matchAll.Value.Action is null,
            "Get did not read the stored default rule");
        var named = await admin.GetRuleAsync(topic, subscription, selected, token);
        Require(named.GetRawResponse().Status == 200, "named rule Get did not succeed");
        CheckNamed(named.Value);
        int missingStatus;
        try
        {
            await admin.GetRuleAsync(topic, subscription, "missing", token);
            throw new InvalidOperationException("missing rule returned a definition");
        }
        catch (ServiceBusException error) when (
            error.Reason == ServiceBusFailureReason.MessagingEntityNotFound
            && error.InnerException is RequestFailedException { Status: 404 } failure)
        {
            missingStatus = failure.Status;
        }

        var pages = new List<Page<RuleProperties>>();
        await foreach (var page in admin.GetRulesAsync(topic, subscription, token).AsPages())
        {
            Require(pages.Count < 2, "unexpected third rule page");
            pages.Add(page);
        }
        Require(pages.Count == 2 && pages[0].Values.Count == 100 && pages[1].Values.Count == 1
            && pages[0].ContinuationToken == "100" && pages[1].ContinuationToken is null
            && pages.All(page => page.GetRawResponse().Status == 200), "incorrect rule continuation");
        var first = pages[0].Values;
        Require(first[0].Name == "$Default" && first[0].Filter is TrueRuleFilter
            && first.Skip(1).Select(rule => rule.Name).SequenceEqual(
                Enumerable.Range(1, 99).Select(index => FormattableString.Invariant($"r{index:000}")))
            && first.Skip(2).All(rule => rule.Filter is FalseRuleFilter && rule.Action is null),
            "rule list did not preserve the stored canonical order and filters");
        var correlation = (CorrelationRuleFilter)first[1].Filter;
        Require(correlation.Subject == "route<&>" && correlation.MessageId == " \t"
            && correlation.ApplicationProperties[" "] is string space && space == " \t"
            && correlation.ApplicationProperties["int"] is int i && i == 7
            && correlation.ApplicationProperties["long"] is long l && l == 7,
            "correlation XML did not preserve the stored scalar types");
        CheckNamed(pages[1].Values[0]);

        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        Require(loopback.Requests.SequenceEqual(new[] { get, get, get,
            get + "&$skip=0&$top=100", get + "&$skip=100&$top=100" })
            && loopback.Paths.SequenceEqual(new[] { catalog + "/$default", catalog + "/z-selected",
                catalog + "/missing", catalog, catalog }), "unexpected rule request transcript");
        Console.WriteLine("SWITCHYARD_ATOM_RULE_READ_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
            statuses = new[] { matchAll.GetRawResponse().Status, named.GetRawResponse().Status,
                missingStatus, pages[0].GetRawResponse().Status, pages[1].GetRawResponse().Status },
            page_sizes = pages.Select(page => page.Values.Count).ToArray(),
            continuations = pages.Select(page => page.ContinuationToken).ToArray(),
            names = pages.SelectMany(page => page.Values).Select(rule => rule.Name).ToArray(),
            correlation_message_id = correlation.MessageId,
            correlation_space_value = correlation.ApplicationProperties[" "],
        }));
    }

    private static void CheckNamed(RuleProperties rule)
    {
        Require(rule.Name == "Z-Selected" && rule.Filter is SqlRuleFilter filter
            && filter.SqlExpression == "score < 7" && filter.Parameters.Count == 0
            && rule.Action is SqlRuleAction action && action.SqlExpression == "SET user.tag = 'a&b'"
            && action.Parameters.Count == 0, "named rule lost its stored SQL filter or action");
    }
}

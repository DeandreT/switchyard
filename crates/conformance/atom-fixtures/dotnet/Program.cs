using System.Text.Json;

return await SdkCustody.RunAsync(args, async arguments =>
{
    if (arguments.Length != 5 && !(arguments.Length == 6 && arguments[5] is
        "subscription-get" or "queue-definitions" or "topic-definitions" or "finite-topic-definitions" or "subscription-definitions"
        or "queue-delete" or "subscription-delete" or "topic-delete" or "rule-reads" or "rule-writes"))
    {
        Console.Error.WriteLine(
            "usage: <declared-current|previous> <absolute-fixture-root> <absolute-approved-assets.json> <expected-entry-sha256> <expected-approval-sha256> [subscription-get|queue-definitions|topic-definitions|finite-topic-definitions|subscription-definitions|queue-delete|subscription-delete|topic-delete|rule-reads|rule-writes]");
        return 2;
    }

    using var inputs = new FixtureInputs(arguments);
    string? mode = arguments.Length == 6 ? arguments[5] : null;
    if (mode == "subscription-get")
    {
        await SubscriptionGetControls.RunAsync(inputs);
    }
    else if (mode is "queue-definitions" or "queue-delete")
    {
        await QueueDefinitionControls.RunAsync(inputs, delete: mode == "queue-delete");
    }
    else if (mode == "topic-definitions")
    {
        await TopicDefinitionControls.RunAsync(inputs);
    }
    else if (mode == "finite-topic-definitions")
    {
        await FiniteTopicDefinitionControls.RunAsync(inputs);
    }
    else if (mode == "subscription-definitions")
    {
        await SubscriptionDefinitionControls.RunAsync(inputs);
    }
    else if (mode == "subscription-delete")
    {
        await SubscriptionDeleteControls.RunAsync(inputs);
    }
    else if (mode == "topic-delete")
    {
        await TopicDeleteControls.RunAsync(inputs);
    }
    else if (mode == "rule-reads")
    {
        await RuleReadControls.RunAsync(inputs);
    }
    else if (mode == "rule-writes")
    {
        await RuleWriteControls.RunAsync(inputs);
    }
    else
    {
        await AdministrationControls.RunAsync(inputs);
    }
    inputs.VerifyUnchanged();
    Console.WriteLine("SWITCHYARD_ATOM_COMPLETE " + JsonSerializer.Serialize(new
    {
        schema = 1,
        nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
        selector = inputs.Selector,
        transport = mode is "queue-definitions" or "topic-definitions" or "finite-topic-definitions" or "subscription-definitions"
            or "queue-delete" or "subscription-delete" or "topic-delete" or "rule-reads" or "rule-writes"
            ? "pinned-loopback-https" : "in-memory-no-network",
        response_evidence = mode switch
        {
            "subscription-get" => "rust-test-https-captures-in-memory-sdk-controls",
            "queue-definitions" or "topic-definitions" or "finite-topic-definitions" or "subscription-definitions"
                or "queue-delete" or "subscription-delete" or "topic-delete" or "rule-reads" or "rule-writes" => "live-task-owned-atom-https-owner",
            _ => "synthetic-fixtures",
        },
        fixture_inputs = inputs.Fingerprints,
    }));
    return 0;
});

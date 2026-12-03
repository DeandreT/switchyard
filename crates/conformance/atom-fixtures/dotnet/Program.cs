using System.Text.Json;

return await SdkCustody.RunAsync(args, async arguments =>
{
    if (arguments.Length != 5 && !(arguments.Length == 6 && arguments[5] is "subscription-get" or "queue-definitions" or "topic-definitions"))
    {
        Console.Error.WriteLine(
            "usage: <declared-current|previous> <absolute-fixture-root> <absolute-approved-assets.json> <expected-entry-sha256> <expected-approval-sha256> [subscription-get|queue-definitions|topic-definitions]");
        return 2;
    }

    using var inputs = new FixtureInputs(arguments);
    string? mode = arguments.Length == 6 ? arguments[5] : null;
    if (mode == "subscription-get")
    {
        await SubscriptionGetControls.RunAsync(inputs);
    }
    else if (mode == "queue-definitions")
    {
        await QueueDefinitionControls.RunAsync(inputs);
    }
    else if (mode == "topic-definitions")
    {
        await TopicDefinitionControls.RunAsync(inputs);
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
        transport = mode is "queue-definitions" or "topic-definitions" ? "pinned-loopback-https" : "in-memory-no-network",
        response_evidence = mode switch
        {
            "subscription-get" => "rust-test-https-captures-in-memory-sdk-controls",
            "queue-definitions" or "topic-definitions" => "live-task-owned-atom-https-owner",
            _ => "synthetic-fixtures",
        },
        fixture_inputs = inputs.Fingerprints,
    }));
    return 0;
});

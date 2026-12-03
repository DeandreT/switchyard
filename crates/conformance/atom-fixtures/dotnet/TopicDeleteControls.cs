using System.Text.Json;
using Azure;
using Azure.Messaging.ServiceBus;
using static FixtureInputs;

internal static class TopicDeleteControls
{
    internal static async Task RunAsync(FixtureInputs inputs)
    {
        string empty = $"sdk-delete-empty-{inputs.Selector}";
        string waiting = $"sdk-delete-waiting-{inputs.Selector}";
        string queue = $"sdk-delete-queue-{inputs.Selector}";
        string sibling = $"/{waiting}/subscriptions/second";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        // Run with the pin's ordinary retry policy. The exact request sequence
        // detects a replay of the conflict rather than disabling retries.
        using var loopback = new DefinitionLoopback(7, true, "/" + empty, "/" + waiting, sibling, "/" + queue);
        var admin = loopback.Admin;
        var token = deadline.Token;

        using var hidden = await admin.DeleteTopicAsync(empty, token);
        Require(hidden.Status == 200 && (hidden.ContentStream is null || hidden.ContentStream.ReadByte() == -1),
            "empty topic hide did not return empty 200");
        try
        {
            await admin.GetTopicAsync(empty, token);
            throw new InvalidOperationException("hidden topic remains visible");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
        int waitingStatus;
        int beforeWaiting = loopback.Requests.Count;
        try
        {
            await admin.DeleteTopicAsync(waiting, token);
            throw new InvalidOperationException("Delete reported success while a child job was pending");
        }
        catch (ServiceBusException error) when (error.IsTransient && error.InnerException is RequestFailedException { Status: 409 } response)
        {
            waitingStatus = response.Status;
        }
        int waitingAttempts = loopback.Requests.Count - beforeWaiting;
        Require(waitingAttempts == 1, "the SDK repeated Delete after the waiting response");
        var parent = await admin.GetTopicAsync(waiting, token);
        var child = await admin.GetSubscriptionAsync(waiting, "second", token);
        Require(parent.Value.Name == waiting && child.Value.SubscriptionName == "second",
            "a waiting response hid the topic or a live sibling");
        using var queueHidden = await admin.DeleteQueueAsync(queue, token);
        Require(queueHidden.Status == 200 && (queueHidden.ContentStream is null || queueHidden.ContentStream.ReadByte() == -1),
            "the same singleton handler did not acknowledge a queue hide");
        try
        {
            await admin.GetQueueAsync(queue, token);
            throw new InvalidOperationException("hidden queue remains visible");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }

        string delete = $"DELETE empty api-version={inputs.ApiVersion}";
        string get = $"GET read api-version={inputs.ApiVersion}&enrich=False";
        Require(loopback.Requests.SequenceEqual(new[] { delete, get, delete, get, get, delete, get })
            && loopback.Paths.SequenceEqual(new[] { "/" + empty, "/" + empty, "/" + waiting, "/" + waiting, sibling, "/" + queue, "/" + queue }),
            "pinned topic Delete request shape drift");
        Console.WriteLine("SWITCHYARD_ATOM_TOPIC_DELETE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = loopback.Requests, paths = loopback.Paths,
            hidden_status = hidden.Status, waiting_status = waitingStatus,
            retry_policy = "default", waiting_delete_attempts = waitingAttempts,
            waiting_exception = "transient ServiceBusException", topic_and_sibling_visible = true,
            queue_hidden_status = queueHidden.Status,
        }));
    }
}

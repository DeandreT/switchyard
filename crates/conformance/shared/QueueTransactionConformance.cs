using System.Diagnostics.Tracing;
using System.Transactions;
using Azure;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;

internal static class QueueTransactionConformance
{
    internal static async Task<int> RunAsync(
        string host, string endpoint, string queue, string keyName, string key)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        CancellationToken cancellation = deadline.Token;
        var options = new ServiceBusClientOptions
        {
            CustomEndpointAddress = new Uri(endpoint),
            TransportType = ServiceBusTransportType.AmqpTcp,
            CertificateValidationCallback = (_, _, _, _) => true,
            EnableCrossEntityTransactions = false,
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(8) },
        };

        await using var client = new ServiceBusClient(host, new AzureNamedKeyCredential(keyName, key), options);
        await using ServiceBusSender sender = client.CreateSender(queue);
        await using ServiceBusSender otherSender = client.CreateSender("other");
        await using ServiceBusReceiver receiver = client.CreateReceiver(queue, new ServiceBusReceiverOptions
        {
            PrefetchCount = 0,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        });
        await using var observer = new ServiceBusClient(host, new AzureNamedKeyCredential(keyName, key), options);
        await using ServiceBusReceiver observerReceiver = observer.CreateReceiver(queue);

        // Acquire an ordinary lock first and establish the SDK's usual CBS
        // grant before it opens the transaction controller.
        ServiceBusReceivedMessage? seed = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(8), cancellation);
        Require(seed?.MessageId == "settlement-seed", "missing ordinary settlement seed");
        ServiceBusReceivedMessage locked = seed!;
        Require(locked.SequenceNumber == 1, "wrong settlement seed sequence");

        Console.WriteLine("SDK_TRANSACTION_PHASE commit-send-and-complete");
        using (TransactionScope commit = Begin())
        {
            await sender.SendMessageAsync(Message("commit-a"), cancellation);
            await receiver.CompleteMessageAsync(locked, cancellation);
            await sender.SendMessageAsync(Message("commit-b"), cancellation);
            using (var outside = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                ServiceBusReceivedMessage? stillLocked = await observerReceiver.PeekMessageAsync(1, cancellation);
                Require(stillLocked?.MessageId == "settlement-seed" && stillLocked.SequenceNumber == 1,
                    "completed seed disappeared before discharge");
                ServiceBusReceivedMessage? hidden = await observerReceiver.PeekMessageAsync(2, cancellation);
                Require(hidden is null, "staged message became visible before discharge");
                outside.Complete();
            }
            commit.Complete();
        }
        await ObserveCommitted(observerReceiver, "commit-a", 2, cancellation);
        await ObserveCommitted(observerReceiver, "commit-b", 3, cancellation);

        Console.WriteLine("SDK_TRANSACTION_PHASE explicit-scope-rollback");
        await RollBack(
            "scope-disposal",
            () => sender.SendMessageAsync(Message("rolled-back"), cancellation),
            cancellation);

        Console.WriteLine("SDK_TRANSACTION_PHASE reject-cross-primary");
        await RollBack("cross-primary", async () =>
        {
            await sender.SendMessageAsync(Message("cross-queue-first"), cancellation);
            await MustRefuse(
                () => otherSender.SendMessageAsync(Message("cross-queue-second"), cancellation),
                "cross-primary", "transaction requires the same retained ordinary primary");
        }, cancellation);

        Console.WriteLine("SDK_TRANSACTION_PHASE reject-batch-envelope");
        await RollBack("batch-envelope",
            () => MustRefuse(
                () => sender.SendMessagesAsync([Message("batch-first"), Message("batch-second")], cancellation),
                "batch-envelope", "unsupported transactional transfer or disposition"),
            cancellation);
        Require(await observerReceiver.PeekMessageAsync(4, cancellation) is null,
            "rollback or unsupported transaction made a message visible");
        Console.WriteLine("SDK_QUEUE_TRANSACTIONS_VERIFIED commit=2-sends+complete rollback=1-send refused=cross-primary,batch-envelope");
        return 0;
    }

    private static TransactionScope Begin() =>
        new(TransactionScopeOption.RequiresNew,
            new TransactionOptions
            {
                IsolationLevel = IsolationLevel.Serializable,
                Timeout = TimeSpan.FromSeconds(30),
            },
            TransactionScopeAsyncFlowOption.Enabled);

    private static async Task RollBack(string phase, Func<Task> stage, CancellationToken cancellation)
    {
        using var observation = new RollbackObservation();
        using (TransactionScope scope = Begin())
        {
            observation.Track(Transaction.Current!.TransactionInformation.LocalIdentifier);
            await stage();
        }
        // Both pins send fail=true asynchronously from their rollback
        // callback. Scope disposal alone is not the coordinator's answer.
        await observation.WaitAsync(cancellation);
        Console.WriteLine($"SDK_TRANSACTION_ROLLBACK_ACKNOWLEDGED phase={phase}");
    }

    private static ServiceBusMessage Message(string id)
    {
        var message = new ServiceBusMessage(new BinaryData(new byte[] { 0, 255, 83, 87 }))
        {
            MessageId = id,
            CorrelationId = $"correlation-{id}",
            Subject = "orders.transaction",
            ContentType = "application/octet-stream",
        };
        message.ApplicationProperties["phase"] = id;
        message.ApplicationProperties["attempt"] = 7;
        AmqpAnnotatedMessage raw = message.GetRawAmqpMessage();
        raw.Header.Durable = true;
        raw.Header.Priority = 7;
        raw.Properties.UserId = new byte[] { 1, 0, 255 };
        raw.Properties.ContentEncoding = "binary";
        raw.DeliveryAnnotations["x-switchyard-transaction-delivery"] = id;
        raw.MessageAnnotations["x-switchyard-transaction-message"] = id;
        raw.Footer["x-switchyard-transaction-footer"] = id;
        return message;
    }

    private static async Task ObserveCommitted(
        ServiceBusReceiver observer, string id, long sequence, CancellationToken cancellation)
    {
        ServiceBusReceivedMessage? message = await observer.PeekMessageAsync(sequence, cancellation);
        Require(message is not null && message.SequenceNumber == sequence && message.MessageId == id,
            $"missing exact committed message {id} at sequence {sequence}");
        Require(message!.Body.ToMemory().Span.SequenceEqual(new byte[] { 0, 255, 83, 87 }) &&
            message.CorrelationId == $"correlation-{id}" && message.Subject == "orders.transaction" &&
            Equals(message.ApplicationProperties["phase"], id) &&
            Equals(message.ApplicationProperties["attempt"], 7),
            $"committed message {id} lost its SDK-visible envelope");
    }

    private static async Task MustRefuse(Func<Task> send, string surface, string expectedDescription)
    {
        try
        {
            await send();
        }
        catch (ServiceBusException exception) when (
            // Both pinned clients classify these AMQP conditions as GeneralError.
            // Require the endpoint's specific refusal, not a generic failure.
            exception.Reason == ServiceBusFailureReason.GeneralError &&
            exception.Message.Contains(expectedDescription, StringComparison.Ordinal))
        {
            Console.WriteLine($"SDK_TRANSACTION_REFUSED surface={surface} reason={exception.Reason}");
            return;
        }
        throw new InvalidOperationException($"unsupported transactional surface was accepted: {surface}");
    }

    private static void Require(bool verified, string message)
    {
        if (!verified)
        {
            throw new InvalidOperationException(message);
        }
    }

    private sealed class RollbackObservation : EventListener
    {
        private readonly TaskCompletionSource completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile string? transaction;

        internal void Track(string localTransactionId) => transaction = localTransactionId;

        protected override void OnEventSourceCreated(EventSource eventSource)
        {
            if (eventSource.Name == "Azure-Messaging-ServiceBus")
            {
                EnableEvents(eventSource, EventLevel.Informational);
            }
        }

        protected override void OnEventWritten(EventWrittenEventArgs data)
        {
            if (data.EventSource.Name != "Azure-Messaging-ServiceBus" ||
                data.EventName is not ("TransactionDischarged" or "TransactionDischargeException") ||
                data.Payload is not { Count: 3 } payload ||
                payload[0] is not string local || local != transaction)
            {
                return;
            }
            // Pinned SDKs emit this success event only after the original
            // controller DischargeAsync succeeds. Ignore uncorrelated events.
            if (data.EventName == "TransactionDischarged" && payload[2] is true)
            {
                completion.TrySetResult();
            }
            else
            {
                completion.TrySetException(new InvalidOperationException("SDK rollback discharge failed"));
            }
        }

        internal Task WaitAsync(CancellationToken cancellation) =>
            completion.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellation);
    }
}

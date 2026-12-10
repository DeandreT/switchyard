using System.Diagnostics.Tracing;
using System.Transactions;
using Azure;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;

internal static class PlacementGroupTransactionConformance
{
    internal static async Task<int> RunAsync(
        string host,
        string endpoint,
        string ordersQueue,
        string otherQueue,
        string staleQueue,
        string topic,
        string auditSubscription,
        string settleSubscription,
        string keyName,
        string key)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(120));
        CancellationToken cancellation = deadline.Token;
        var options = new ServiceBusClientOptions
        {
            CustomEndpointAddress = new Uri(endpoint),
            TransportType = ServiceBusTransportType.AmqpTcp,
            CertificateValidationCallback = (_, _, _, _) => true,
            EnableCrossEntityTransactions = true,
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        };
        var observerOptions = new ServiceBusClientOptions
        {
            CustomEndpointAddress = new Uri(endpoint),
            TransportType = ServiceBusTransportType.AmqpTcp,
            CertificateValidationCallback = (_, _, _, _) => true,
            EnableCrossEntityTransactions = false,
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        };

        await using var client = new ServiceBusClient(host, new AzureNamedKeyCredential(keyName, key), options);
        await using ServiceBusReceiver ordersReceiver = client.CreateReceiver(ordersQueue, new ServiceBusReceiverOptions
        {
            PrefetchCount = 0,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        });
        await using ServiceBusReceiver subReceiver = client.CreateReceiver(topic, settleSubscription, new ServiceBusReceiverOptions
        {
            PrefetchCount = 0,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        });
        await using ServiceBusReceiver staleReceiver = client.CreateReceiver(staleQueue, new ServiceBusReceiverOptions
        {
            PrefetchCount = 0,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        });
        await using ServiceBusSender ordersSender = client.CreateSender(ordersQueue);
        await using ServiceBusSender otherSender = client.CreateSender(otherQueue);
        await using ServiceBusSender topicSender = client.CreateSender(topic);

        await using var observer = new ServiceBusClient(host, new AzureNamedKeyCredential(keyName, key), observerOptions);
        await using ServiceBusReceiver observerOrders = observer.CreateReceiver(ordersQueue);
        await using ServiceBusReceiver observerOther = observer.CreateReceiver(otherQueue);
        await using ServiceBusReceiver observerAudit = observer.CreateReceiver(topic, auditSubscription);
        await using ServiceBusReceiver observerSettle = observer.CreateReceiver(topic, settleSubscription);
        await using ServiceBusReceiver observerStale = observer.CreateReceiver(staleQueue);

        // Receive-first outside any transaction: establishes CBS grant and retained deliveries
        // before opening the transaction coordinator.
        Console.WriteLine("SDK_GROUP_TX_PHASE receive-first-auth");
        ServiceBusReceivedMessage? seedOrders = await ordersReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), cancellation);
        Require(seedOrders?.MessageId == "seed-orders", "missing ordinary orders settlement seed");
        ServiceBusReceivedMessage? seedSub = await subReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), cancellation);
        Require(seedSub?.MessageId == "seed-sub", "missing ordinary subscription settlement seed");
        ServiceBusReceivedMessage? staleSeed = await staleReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), cancellation);
        Require(staleSeed?.MessageId == "stale-seed", "missing stale-target seed delivery");

        // Phase 1: Atomic multi-entity commit (queue send + topic fanout with SQL action +
        // ordinary queue Complete + ordinary subscription Complete).
        Console.WriteLine("SDK_GROUP_TX_PHASE atomic-multi-entity-commit");
        using (TransactionScope commit = Begin())
        {
            await otherSender.SendMessageAsync(Message("sdk-tx-other", "other"), cancellation);
            await topicSender.SendMessageAsync(Message("sdk-tx-topic", "tx"), cancellation);
            await ordersReceiver.CompleteMessageAsync(seedOrders!, cancellation);
            await subReceiver.CompleteMessageAsync(seedSub!, cancellation);

            // Outside suppressed connection sees pre-discharge isolation.
            using (var outside = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                ServiceBusReceivedMessage? stillLockedOrder = await observerOrders.PeekMessageAsync(seedOrders!.SequenceNumber, cancellation);
                Require(stillLockedOrder?.MessageId == "seed-orders", "completed orders seed disappeared before discharge");
                ServiceBusReceivedMessage? stillLockedSub = await observerSettle.PeekMessageAsync(seedSub!.SequenceNumber, cancellation);
                Require(stillLockedSub?.MessageId == "seed-sub", "completed subscription seed disappeared before discharge");
                Require(await observerOther.PeekMessageAsync(1, cancellation) is null, "staged queue send became visible before discharge");
                Require(await observerAudit.PeekMessageAsync(1, cancellation) is null, "staged topic publish became visible before discharge");
                outside.Complete();
            }

            commit.Complete();
        }

        // Verify post-commit visibility from independent outside connection.
        await ObserveCommitted(observerOther, "sdk-tx-other", 1, "other", expectTagged: false, cancellation);
        await ObserveCommitted(observerAudit, "sdk-tx-topic", 1, "tx", expectTagged: true, cancellation);
        Require(await observerOrders.PeekMessageAsync(seedOrders!.SequenceNumber, cancellation) is null,
            "committed orders completion did not remove seed");

        // Phase 2: Explicit rollback discharge verified by SDK EventListener acknowledgment.
        Console.WriteLine("SDK_GROUP_TX_PHASE explicit-rollback-discharge");
        await RollBack(
            "scope-disposal",
            () => otherSender.SendMessageAsync(Message("sdk-rolled-back", "other"), cancellation),
            cancellation);
        Require(await observerOther.PeekMessageAsync(2, cancellation) is null,
            "rolled-back message became visible on other queue");

        // Phase 3: Flowing-scope marked ScheduleMessageAsync refused before dispatch AND marks
        // the live transaction rollback-only so subsequent commit is refused and earlier staged
        // send does not commit. Compare with suppressed-scope unmarked ScheduleMessageAsync.
        Console.WriteLine("SDK_GROUP_TX_PHASE marked-schedule-rollback-only-vs-unmarked");
        bool commitRefused = false;
        try
        {
            using TransactionScope poisoned = Begin();
            await otherSender.SendMessageAsync(Message("sdk-poisoned-send", "other"), cancellation);
            await MustRefuse(
                () => ordersSender.ScheduleMessageAsync(
                    Message("sdk-marked-sched", "sched"),
                    DateTimeOffset.UtcNow.AddMinutes(10),
                    cancellation),
                "marked-schedule");
            poisoned.Complete();
        }
        catch (TransactionException ex) when (
            ex.InnerException is ServiceBusException sb &&
            sb.Message.Contains("transaction was marked for rollback", StringComparison.Ordinal))
        {
            commitRefused = true;
            Console.WriteLine($"SDK_GROUP_TX_COMMIT_REFUSED phase=marked-schedule type={ex.GetType().Name} inner={sb.Message}");
        }
        Require(commitRefused, "commit after transaction-marked scheduling refusal must abort");
        Require(await observerOther.PeekMessageAsync(2, cancellation) is null,
            "earlier staged send committed despite rollback-only poisoning");

        long unmarkedSchedSeq;
        using (var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
        {
            unmarkedSchedSeq = await ordersSender.ScheduleMessageAsync(
                Message("sdk-unmarked-sched", "sched"),
                DateTimeOffset.UtcNow.AddMinutes(10),
                cancellation);
            suppressed.Complete();
        }
        Require(unmarkedSchedSeq > 0, "unmarked suppressed schedule must succeed independently");
        Console.WriteLine($"SDK_GROUP_TX_UNMARKED_SCHEDULE sequence={unmarkedSchedSeq}");

        // Phase 4: Refused transaction-marked batch envelope.
        Console.WriteLine("SDK_GROUP_TX_PHASE reject-batch-envelope");
        await RollBack("batch-envelope",
            () => MustRefuse(
                () => otherSender.SendMessagesAsync(
                    [Message("sdk-batch-1", "other"), Message("sdk-batch-2", "other")],
                    cancellation),
                "batch-envelope"),
            cancellation);

        // Phase 5: Stale on-link Complete must fail with non-fallback rejection and leave
        // the locked message unsettled (no management update-disposition fallback).
        Console.WriteLine("SDK_GROUP_TX_PHASE stale-complete-non-fallback");
        await RollBack("stale-complete",
            () => MustRefuse(
                () => staleReceiver.CompleteMessageAsync(staleSeed!, cancellation),
                "stale-complete"),
            cancellation);
        ServiceBusReceivedMessage? stillStale = await observerStale.PeekMessageAsync(staleSeed!.SequenceNumber, cancellation);
        Require(stillStale?.MessageId == "stale-seed",
            "stale transactional Complete unexpectedly settled the message");

        Require(await observerOther.PeekMessageAsync(2, cancellation) is null,
            "unexpected extra message appeared on other queue after refusals");

        Console.WriteLine("SDK_PLACEMENT_GROUP_TRANSACTIONS_VERIFIED commit=multi-entity rollback=1-send poisoned=marked-schedule unmarked=schedule refused=batch-envelope,stale-complete");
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
        await observation.WaitAsync(cancellation);
        Console.WriteLine($"SDK_GROUP_TX_ROLLBACK_ACKNOWLEDGED phase={phase}");
    }

    private static ServiceBusMessage Message(string id, string kind)
    {
        var message = new ServiceBusMessage(new BinaryData(new byte[] { 0, 255, 83, 87 }))
        {
            MessageId = id,
            CorrelationId = $"correlation-{id}",
            Subject = "placement.transaction",
            ContentType = "application/octet-stream",
        };
        message.ApplicationProperties["phase"] = id;
        message.ApplicationProperties["kind"] = kind;
        message.ApplicationProperties["attempt"] = 7;
        AmqpAnnotatedMessage raw = message.GetRawAmqpMessage();
        raw.Header.Durable = true;
        raw.Header.Priority = 7;
        raw.Properties.UserId = new byte[] { 1, 0, 255 };
        raw.Properties.ContentEncoding = "binary";
        raw.DeliveryAnnotations["x-switchyard-group-delivery"] = id;
        raw.MessageAnnotations["x-switchyard-group-message"] = id;
        raw.Footer["x-switchyard-group-footer"] = id;
        return message;
    }

    private static async Task ObserveCommitted(
        ServiceBusReceiver observer,
        string id,
        long minSequence,
        string expectedKind,
        bool expectTagged,
        CancellationToken cancellation)
    {
        ServiceBusReceivedMessage? message = await observer.PeekMessageAsync(minSequence, cancellation);
        Require(message is not null && message.MessageId == id,
            $"missing exact committed message {id} from sequence {minSequence}");
        Require(message!.Body.ToMemory().Span.SequenceEqual(new byte[] { 0, 255, 83, 87 }) &&
            message.CorrelationId == $"correlation-{id}" &&
            message.Subject == "placement.transaction" &&
            Equals(message.ApplicationProperties["phase"], id) &&
            Equals(message.ApplicationProperties["kind"], expectedKind) &&
            Equals(message.ApplicationProperties["attempt"], 7),
            $"committed message {id} lost its SDK-visible envelope");
        if (expectTagged)
        {
            Require(message.ApplicationProperties.TryGetValue("tagged", out object? tagged) && Equals(tagged, "yes"),
                $"committed topic fanout message {id} missed SQL action overlay");
        }
    }

    private static async Task MustRefuse(Func<Task> action, string surface)
    {
        try
        {
            await action();
        }
        catch (ServiceBusException exception)
        {
            Console.WriteLine($"SDK_GROUP_TX_REFUSED surface={surface} reason={exception.Reason} message={exception.Message}");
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
            if (data.EventName == "TransactionDischarged" && payload[2] is true)
            {
                completion.TrySetResult();
            }
            else if (data.EventName == "TransactionDischargeException")
            {
                completion.TrySetException(new InvalidOperationException(
                    $"transaction rollback discharge failed: {payload[2]}"));
            }
        }

        internal Task WaitAsync(CancellationToken cancellation) => completion.Task.WaitAsync(cancellation);
    }
}

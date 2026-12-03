using System.Security.Cryptography;
using System.Text.Json;
using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal static class QueueDefinitionControls
{
    internal static async Task RunAsync(FixtureInputs inputs, bool delete)
    {
        var endpoint = new Uri(Required("SWITCHYARD_ATOM_QUEUE_ENDPOINT"), UriKind.Absolute);
        Require(endpoint.Scheme == "https" && endpoint.Host == "127.0.0.1" && !endpoint.IsDefaultPort
            && endpoint.PathAndQuery == "/" && endpoint.UserInfo == "" && endpoint.Fragment == "",
            "require an isolated IPv4 HTTPS endpoint");
        byte[] pin = Convert.FromHexString(Required("SWITCHYARD_ATOM_QUEUE_LEAF_SHA256"));
        Require(pin.Length == 32, "invalid fixture leaf pin");
        string token = Required("SWITCHYARD_ATOM_QUEUE_TOKEN");
        string queue = $"sdk-queue-{inputs.Selector}";
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        using var client = new HttpClient(new HttpClientHandler
        {
            UseProxy = false,
            UseCookies = false,
            AllowAutoRedirect = false,
            ServerCertificateCustomValidationCallback = (request, cert, _, _) =>
                request.RequestUri is not null && endpoint.IsBaseOf(request.RequestUri)
                && cert is not null && CryptographicOperations.FixedTimeEquals(SHA256.HashData(cert.RawData), pin),
        });
        var transport = new LoopbackTransport(endpoint, queue, delete ? 9 : 6, new HttpClientTransport(client));
        var admin = new ServiceBusAdministrationClient("fixture.invalid", new Token(token),
            new ServiceBusAdministrationClientOptions { Transport = transport, Retry = { MaxRetries = 0 } });

        var options = new CreateQueueOptions(queue)
        {
            LockDuration = TimeSpan.FromMilliseconds(60001),
            DefaultMessageTimeToLive = TimeSpan.FromSeconds(10),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
            MaxDeliveryCount = 14,
            DeadLetteringOnMessageExpiration = false,
        };
        var created = await admin.CreateQueueAsync(options, deadline.Token);
        Require(created.GetRawResponse().Status == 201 && created.Value.Name == queue, "wrong Create response");
        var selected = await admin.GetQueueAsync(queue, deadline.Token);
        Require(selected.Value.LockDuration == options.LockDuration && selected.Value.MaxDeliveryCount == 14
            && selected.Value.DefaultMessageTimeToLive == options.DefaultMessageTimeToLive
            && selected.Value.RequiresDuplicateDetection && !selected.Value.DeadLetteringOnMessageExpiration,
            "unexpected persisted queue definition");
        selected.Value.MaxDeliveryCount = 17;
        selected.Value.DefaultMessageTimeToLive = TimeSpan.MaxValue;
        var updated = await admin.UpdateQueueAsync(selected.Value, deadline.Token);
        var final = await admin.GetQueueAsync(queue, deadline.Token);
        Require(updated.Value.MaxDeliveryCount == 17 && final.Value.MaxDeliveryCount == 17
            && final.Value.DefaultMessageTimeToLive == TimeSpan.MaxValue, "incorrect Update or TTL clear");

        try
        {
            await admin.CreateQueueAsync(options, deadline.Token);
            throw new InvalidOperationException("duplicate create was accepted");
        }
        catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
        try
        {
            await admin.GetQueueRuntimePropertiesAsync(queue, deadline.Token);
            throw new InvalidOperationException("runtime data was fabricated");
        }
        catch (ArgumentException) { }
        var expected = new List<string>
        {
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT replace api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=False",
            $"PUT start api-version={inputs.ApiVersion}",
            $"GET read api-version={inputs.ApiVersion}&enrich=True",
        };
        if (delete)
        {
            using var hidden = await admin.DeleteQueueAsync(queue, deadline.Token);
            Require(hidden.Status == 200 && (hidden.ContentStream is null || hidden.ContentStream.ReadByte() == -1),
                "Delete did not acknowledge the hide with an empty 200");
            try
            {
                await admin.GetQueueAsync(queue, deadline.Token);
                throw new InvalidOperationException("the hidden queue was still visible");
            }
            catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
            try
            {
                await admin.DeleteQueueAsync(queue, deadline.Token);
                throw new InvalidOperationException("Delete reported a second hide");
            }
            catch (ServiceBusException error) when (error.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
            expected.Add($"DELETE empty api-version={inputs.ApiVersion}");
            expected.Add($"GET read api-version={inputs.ApiVersion}&enrich=False");
            expected.Add($"DELETE empty api-version={inputs.ApiVersion}");
        }
        Require(transport.Requests.SequenceEqual(expected), "pinned request method/profile/condition drift");
        Console.WriteLine("SWITCHYARD_ATOM_QUEUE_OBSERVATION " + JsonSerializer.Serialize(new
        {
            schema = 1, nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
            selector = inputs.Selector, requests = transport.Requests, profile = final.Value.Name, delete,
        }));
    }

    private static string Required(string name) => Environment.GetEnvironmentVariable(name)
        ?? throw new InvalidOperationException($"missing fixture setting {name}");

    private sealed class Token(string value) : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext request, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return new AccessToken(value, DateTimeOffset.UtcNow.AddMinutes(2));
        }

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext request, CancellationToken cancellation)
            => ValueTask.FromResult(GetToken(request, cancellation));
    }

    private sealed class LoopbackTransport(Uri endpoint, string queue, int maxRequests, HttpClientTransport wire) : HttpPipelineTransport
    {
        internal List<string> Requests { get; } = [];
        public override Request CreateRequest() => wire.CreateRequest();
        public override void Process(HttpMessage message)
        {
            Route(message);
            wire.Process(message);
        }
        public override ValueTask ProcessAsync(HttpMessage message)
        {
            Route(message);
            return wire.ProcessAsync(message);
        }

        private void Route(HttpMessage message)
        {
            var original = message.Request.Uri.ToUri();
            Require(original.Scheme == "https" && original.Host == "fixture.invalid" && original.IsDefaultPort
                && original.AbsolutePath == "/" + queue
                && Requests.Count < maxRequests, "unexpected route or retry");
            string condition;
            if (message.Request.Method == RequestMethod.Delete)
            {
                Require(message.Request.Content is null && !message.Request.Headers.TryGetValue("If-Match", out _),
                    "unexpected Delete body or condition");
                condition = "empty";
            }
            else
            {
                condition = message.Request.Headers.TryGetValue("If-Match", out string? match)
                    ? match == "*" ? "replace" : "unexpected"
                    : message.Request.Method == RequestMethod.Put ? "start" : "read";
            }
            Requests.Add($"{message.Request.Method} {condition} {original.Query.TrimStart('?')}");
            message.Request.Uri.Reset(new Uri(endpoint, original.PathAndQuery));
        }
    }
}

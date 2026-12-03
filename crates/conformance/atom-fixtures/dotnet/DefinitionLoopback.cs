using System.Security.Cryptography;
using System.Text.Json;
using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus.Administration;
using static FixtureInputs;

internal sealed class DefinitionLoopback : IDisposable
{
    private readonly HttpClient client;
    internal ServiceBusAdministrationClient Admin { get; }
    internal List<string> Requests { get; } = [];
    internal List<string> Paths { get; } = [];
    internal List<int> Statuses { get; } = [];

    internal DefinitionLoopback(int requestLimit, params string[] paths) : this(requestLimit, false, paths)
    {
    }

    internal DefinitionLoopback(int requestLimit, bool useDefaultRetries, params string[] paths)
        : this(requestLimit, useDefaultRetries, null, paths) { }

    internal DefinitionLoopback(int requestLimit, bool useDefaultRetries,
        HttpPipelinePolicy? policy, params string[] paths)
    {
        var endpoint = new Uri(Required("SWITCHYARD_ATOM_QUEUE_ENDPOINT"), UriKind.Absolute);
        Require(endpoint.Scheme == "https" && endpoint.Host == "127.0.0.1" && !endpoint.IsDefaultPort
            && endpoint.PathAndQuery == "/" && endpoint.UserInfo == "" && endpoint.Fragment == "",
            "require an isolated IPv4 HTTPS endpoint");
        byte[] pin = Convert.FromHexString(Required("SWITCHYARD_ATOM_QUEUE_LEAF_SHA256"));
        Require(pin.Length == 32, "invalid fixture leaf pin");
        string token = Required("SWITCHYARD_ATOM_QUEUE_TOKEN");
        client = new HttpClient(new HttpClientHandler
        {
            UseProxy = false,
            UseCookies = false,
            AllowAutoRedirect = false,
            ServerCertificateCustomValidationCallback = (request, cert, _, _) =>
                request.RequestUri is not null && endpoint.IsBaseOf(request.RequestUri)
                && cert is not null && CryptographicOperations.FixedTimeEquals(SHA256.HashData(cert.RawData), pin),
        });
        var transport = new LoopbackTransport(endpoint, new HttpClientTransport(client), paths, requestLimit,
            Requests, Paths, Statuses);
        var options = new ServiceBusAdministrationClientOptions { Transport = transport };
        if (policy is not null)
        {
            options.AddPolicy(policy, HttpPipelinePosition.PerCall);
        }
        if (!useDefaultRetries)
        {
            options.Retry.MaxRetries = 0;
        }
        Admin = new ServiceBusAdministrationClient("fixture.invalid", new Token(token), options);
    }

    public void Dispose() => client.Dispose();

    internal static async Task RequireBadRequest(Func<Task> call)
    {
        try
        {
            await call();
        }
        catch (ArgumentException)
        {
            return; // The caller also checks the actual HTTPS status.
        }
        throw new InvalidOperationException("unsupported read did not return Bad Request");
    }

    internal static async Task ReadFirstPage<T>(AsyncPageable<T> values) where T : notnull
    {
        await using var pages = values.AsPages().GetAsyncEnumerator();
        if (await pages.MoveNextAsync())
            throw new InvalidOperationException("unmarked collection returned a page");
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

    private sealed class LoopbackTransport(
        Uri endpoint, HttpClientTransport wire, string[] paths, int requestLimit,
        List<string> requests, List<string> requestedPaths, List<int> statuses) : HttpPipelineTransport
    {
        public override Request CreateRequest() => wire.CreateRequest();
        public override void Process(HttpMessage message)
        {
            Route(message);
            wire.Process(message);
            Observe(message);
        }
        public override async ValueTask ProcessAsync(HttpMessage message)
        {
            Route(message);
            await wire.ProcessAsync(message);
            Observe(message);
        }

        private void Observe(HttpMessage message)
        {
            int status = message.Response.Status;
            statuses.Add(status);
            var uri = message.Request.Uri.ToUri();
            Console.WriteLine("SWITCHYARD_ATOM_HTTPS " + JsonSerializer.Serialize(new
            {
                schema = 1,
                nonce = Environment.GetEnvironmentVariable("SWITCHYARD_SDK_NONCE"),
                request = requests[^1],
                target = uri.PathAndQuery,
                status,
            }));
        }

        private void Route(HttpMessage message)
        {
            var original = message.Request.Uri.ToUri();
            Require(original.Scheme == "https" && original.Host == "fixture.invalid" && original.IsDefaultPort
                && paths.Contains(original.AbsolutePath, StringComparer.OrdinalIgnoreCase)
                && requests.Count < requestLimit, "unexpected route or retry");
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
            requests.Add($"{message.Request.Method} {condition} {original.Query.TrimStart('?')}");
            requestedPaths.Add(original.AbsolutePath.ToLowerInvariant());
            message.Request.Uri.Reset(new Uri(endpoint, original.PathAndQuery));
        }
    }
}

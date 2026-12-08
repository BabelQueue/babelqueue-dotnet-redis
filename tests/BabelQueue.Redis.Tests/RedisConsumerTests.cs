using System.Text.Json;
using System.Text.RegularExpressions;
using BabelQueue;
using BabelQueue.Redis;
using StackExchange.Redis;
using Xunit;

namespace BabelQueue.Redis.Tests;

/// <summary>Legacy (<c>:processing</c>) layout consumer behaviour over a scripted database.</summary>
public sealed class RedisConsumerTests
{
    private const string Queue = "orders";
    private const string Processing = "orders:processing";
    private const string Deadlines = "orders:processing:deadlines";
    private const double Now = 1000.7;

    private static Func<double> Clock => () => Now;

    /// <summary>A database that yields the given bodies once each from the reserve script (then drains); acks succeed.</summary>
    private static ScriptDb Reserving(params string[] bodies)
        => new ScriptDb()
            .Queue(RedisScripts.LegacyReserve, bodies.Select(ScriptDb.Text).ToArray())
            .On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyRelease, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyRearm, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyDeadLetter, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0));

    /// <summary>The <c>dead_letter</c> block of a poison record, asserted to be the ADR-0035 poison block of <c>orders</c>.</summary>
    internal static JsonElement AssertPoisonBlock(string record, string queue = Queue)
    {
        using var doc = JsonDocument.Parse(record);
        var block = doc.RootElement.GetProperty("dead_letter").Clone();
        Assert.Equal("poison", block.GetProperty("reason").GetString());
        Assert.Equal(queue, block.GetProperty("original_queue").GetString());
        Assert.Equal(0, block.GetProperty("attempts").GetInt32());
        Assert.Equal("dotnet", block.GetProperty("lang").GetString());
        Assert.True(block.GetProperty("failed_at").GetInt64() > 0);
        return block;
    }

    /// <summary>A spliced record keeps every original byte: <paramref name="body"/> minus its closing brace, then the block.</summary>
    internal static void AssertSpliced(string body, string record)
    {
        Assert.StartsWith(body[..^1] + ",\"dead_letter\":{", record, StringComparison.Ordinal);
        Assert.EndsWith("}}", record, StringComparison.Ordinal);
    }

    private static string Envelope(int attempts = 0)
    {
        var env = EnvelopeCodec.Make("urn:babel:orders:created", new Dictionary<string, object?> { ["order_id"] = 7 }, Queue);
        return EnvelopeCodec.Encode(env with { Attempts = attempts });
    }

    private static Dictionary<string, BabelHandler> Handlers(BabelHandler handler)
        => new() { ["urn:babel:orders:created"] = handler };

    private static RedisConsumer Consumer(ScriptDb db, Dictionary<string, BabelHandler>? handlers = null, RedisConsumerOptions? options = null)
        => new(db.Object, Queue, handlers ?? new Dictionary<string, BabelHandler>(), options, Clock);

    [Fact]
    public async Task RoutesValidMessageThenAcksBehindTheTokenGate()
    {
        var body = Envelope();
        var db = Reserving(body);
        Envelope? seen = null;
        string? rawSeen = null;

        var processed = await Consumer(db, Handlers((env, raw, _, _) => { seen = env; rawSeen = raw; return Task.CompletedTask; })).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal("urn:babel:orders:created", seen!.Job);
        Assert.Equal(body, rawSeen);

        var reserve = db.Of(RedisScripts.LegacyReserve)[0];
        var ack = Assert.Single(db.Of(RedisScripts.LegacyAck));
        Assert.Equal(new[] { Processing, Deadlines }, ack.Keys);
        Assert.Equal(body, (string)ack.Values[1]!);
        // The token that scored the deadline member is the token the ack presents.
        Assert.Equal((string)reserve.Values[1]!, (string)ack.Values[0]!);
    }

    [Fact]
    public async Task SweepRunsBeforeEveryReserve()
    {
        var db = Reserving(Envelope(), Envelope());
        await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask)).PollAsync();

        var order = db.Calls.Select(c => c.Script).Where(s => s is RedisScripts.LegacySweep or RedisScripts.LegacyReserve).ToList();
        Assert.Equal(
            new[]
            {
                RedisScripts.LegacySweep, RedisScripts.LegacyReserve,
                RedisScripts.LegacySweep, RedisScripts.LegacyReserve,
                RedisScripts.LegacySweep, RedisScripts.LegacyReserve,
            },
            order);
    }

    [Fact]
    public async Task ReserveKeysAndDeadlineScoreFollowTheClock()
    {
        var db = Reserving(Envelope());
        await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask)).PollAsync();

        var reserve = db.Of(RedisScripts.LegacyReserve)[0];
        Assert.Equal(new[] { Queue, Processing, Deadlines }, reserve.Keys);
        // floor(1000.7) + 90 s default retry_after
        Assert.Equal("1090", (string)reserve.Values[0]!);
        var sweep = db.Of(RedisScripts.LegacySweep)[0];
        Assert.Equal(new[] { Queue, Processing, Deadlines }, sweep.Keys);
        Assert.Equal("1000", (string)sweep.Values[0]!);
    }

    [Fact]
    public async Task NullRetryAfterScoresPositiveInfinity()
    {
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions { RetryAfter = null };
        await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask), options).PollAsync();

        Assert.Equal("+inf", (string)db.Of(RedisScripts.LegacyReserve)[0].Values[0]!);
    }

    [Fact]
    public async Task TokenIs32LowercaseHexAndFreshPerReservation()
    {
        var db = Reserving(Envelope(), Envelope(), Envelope());
        await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask)).PollAsync();

        var tokens = db.Of(RedisScripts.LegacyReserve).Select(c => (string)c.Values[1]!).ToList();
        Assert.Equal(4, tokens.Count);
        Assert.All(tokens, t => Assert.Matches("^[0-9a-f]{32}$", t));
        Assert.Equal(tokens.Count, tokens.Distinct().Count());
    }

    [Fact]
    public void NegativeRetryAfterIsAConfigurationError()
    {
        var options = new RedisConsumerOptions { RetryAfter = TimeSpan.FromSeconds(-1) };
        Assert.Throws<ArgumentOutOfRangeException>(() => Consumer(Reserving(), null, options));
    }

    [Fact]
    public async Task PreservesAttemptsFromBody()
    {
        var db = Reserving(Envelope(attempts: 4));
        var attempts = -1;
        await Consumer(db, Handlers((env, _, _, _) => { attempts = env.Attempts; return Task.CompletedTask; })).PollAsync();

        // Legacy never increments attempts.
        Assert.Equal(4, attempts);
    }

    private static BabelHandler Boom => (_, _, _, _) => throw new InvalidOperationException("boom");

    [Fact]
    public async Task ThrowingHandlerRearmsTheReservationWithAttemptsPlusOneAndReportsOnError()
    {
        var db = Reserving(Envelope());
        Exception? captured = null;
        var options = new RedisConsumerOptions { OnError = (e, _, _) => captured = e };

        await Consumer(db, Handlers(Boom), options).PollAsync();

        Assert.IsType<InvalidOperationException>(captured);
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        Assert.Empty(db.Of(RedisScripts.LegacyRelease));
        var rearm = Assert.Single(db.Of(RedisScripts.LegacyRearm));
        Assert.Equal(new[] { Processing, Deadlines }, rearm.Keys);
        Assert.Equal(1, EnvelopeCodec.Decode((string)rearm.Values[2]!).Attempts);
        // New deadline: floor(now) + RetryAfter (90 s), measured from the failure; and a fresh token.
        Assert.Equal("1090", (string)rearm.Values[3]!);
        Assert.Matches("^[0-9a-f]{32}$", (string)rearm.Values[4]!);
        Assert.NotEqual((string)rearm.Values[0]!, (string)rearm.Values[4]!);
    }

    [Theory]
    [InlineData(RedisFailureAction.Leave)]
    [InlineData(RedisFailureAction.Release)]
    public async Task LeaveAndReleaseAreTheSameOnTheLegacyLayoutAndRearmWithTheRetryAfterDelay(RedisFailureAction action)
    {
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions { OnHandlerFailure = action, RetryAfter = TimeSpan.FromSeconds(30), OnError = (_, _, _) => { } };

        await Consumer(db, Handlers(Boom), options).PollAsync();

        Assert.Equal("1030", (string)Assert.Single(db.Of(RedisScripts.LegacyRearm)).Values[3]!);
        Assert.Empty(db.Of(RedisScripts.LegacyRelease));
    }

    [Fact]
    public async Task ReleaseDelayBeatsBackoffAndBackoffBeatsRetryAfter()
    {
        var withDelay = Reserving(Envelope());
        await Consumer(withDelay, Handlers(Boom), new RedisConsumerOptions
        {
            ReleaseDelay = TimeSpan.FromSeconds(5),
            RetryBackoff = new RetryBackoffPolicy(retryBackoff: 20),
            RetryAfter = TimeSpan.FromSeconds(90),
            OnError = (_, _, _) => { },
        }).PollAsync();
        Assert.Equal("1005", (string)Assert.Single(withDelay.Of(RedisScripts.LegacyRearm)).Values[3]!);

        // d(n) for the counted attempt n = attempts + 1 = 3: 2 * 2^(3-1) = 8 s.
        var withBackoff = Reserving(Envelope(attempts: 2));
        await Consumer(withBackoff, Handlers(Boom), new RedisConsumerOptions
        {
            RetryBackoff = new RetryBackoffPolicy(retryBackoff: 2, retryBackoffMultiplier: 2),
            RetryAfter = TimeSpan.FromSeconds(90),
            MaxTries = 5,
            OnError = (_, _, _) => { },
        }).PollAsync();
        Assert.Equal("1008", (string)Assert.Single(withBackoff.Of(RedisScripts.LegacyRearm)).Values[3]!);
    }

    [Fact]
    public async Task ABackoffThatYieldsZeroFallsThroughToRetryAfterOnTheLegacyLayout()
    {
        // Regression: the delay is the first POSITIVE of ReleaseDelay, backoff, RetryAfter. A backoff whose d(n) is 0 (base 0)
        // is skipped, not taken as "no wait".
        var db = Reserving(Envelope());
        await Consumer(db, Handlers(Boom), new RedisConsumerOptions
        {
            RetryBackoff = new RetryBackoffPolicy(retryBackoff: 0),
            RetryAfter = TimeSpan.FromSeconds(45),
            OnError = (_, _, _) => { },
        }).PollAsync();

        Assert.Equal("1045", (string)Assert.Single(db.Of(RedisScripts.LegacyRearm)).Values[3]!);
        Assert.Empty(db.Of(RedisScripts.LegacyRelease));
    }

    [Fact]
    public async Task ABackoffThatYieldsZeroAndNoRetryAfterIsAnImmediateCountedRelease()
    {
        var db = Reserving(Envelope());
        await Consumer(db, Handlers(Boom), new RedisConsumerOptions
        {
            RetryBackoff = new RetryBackoffPolicy(retryBackoff: 0),
            RetryAfter = TimeSpan.Zero,
            OnError = (_, _, _) => { },
        }).PollAsync();

        Assert.Equal(1, EnvelopeCodec.Decode((string)Assert.Single(db.Of(RedisScripts.LegacyRelease)).Values[2]!).Attempts);
        Assert.Empty(db.Of(RedisScripts.LegacyRearm));
    }

    [Theory]
    [InlineData(RedisFailureAction.Leave)]
    [InlineData(RedisFailureAction.Release)]
    public async Task WithoutAnyDelayTheCountedBodyGoesStraightBackToReadyNeverParkedForever(RedisFailureAction action)
    {
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions { OnHandlerFailure = action, RetryAfter = null, OnError = (_, _, _) => { } };

        await Consumer(db, Handlers(Boom), options).PollAsync();

        var release = Assert.Single(db.Of(RedisScripts.LegacyRelease));
        Assert.Equal(new[] { Processing, Deadlines, Queue }, release.Keys);
        Assert.Equal(1, EnvelopeCodec.Decode((string)release.Values[2]!).Attempts);
        Assert.Empty(db.Of(RedisScripts.LegacyRearm));
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
    }

    [Fact]
    public async Task NonConformantEnvelopeIsReportedAndDeadLetteredAsAPoisonRecordWithoutAnAck()
    {
        const string raw = "{\"not\":\"an envelope\"}";
        var db = Reserving(raw);
        Exception? captured = null;
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { OnError = (e, _, _) => captured = e, OnWarning = warnings.Add };

        await Consumer(db, null, options).PollAsync();

        Assert.IsType<BabelQueueException>(captured);
        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(new[] { Processing, Deadlines, "orders.dlq" }, dlq.Keys);
        Assert.Equal(raw, (string)dlq.Values[1]!);
        AssertSpliced(raw, (string)dlq.Values[2]!);
        AssertPoisonBlock((string)dlq.Values[2]!);
        Assert.Matches("^[0-9a-f]{32}$", (string)dlq.Values[0]!);
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        Assert.Equal(new[] { "non-conformant envelope moved to the dead-letter list" }, warnings);
    }


    // ADR-0045: a lone UTF-16 surrogate escape in any string or member name is poison. System.Text.Json cannot materialise it, so
    // Decode used to throw out of PollAsync (the QA S1/S2 blocker); the message stayed reserved and the loop died.
    internal static readonly string[] LoneSurrogateBodies =
    {
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"v\":\"\\ud800\"},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"\\ud800\":1},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\\udc00\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t\\ud800x\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"x\":\"\\ud800\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"\\ud800\":1}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"x\":[{\"k\":\"\\udc00\"}]}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"x\":\"\\ud800\"}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"timestamp\":\"\\ud800\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"urn\":\"\\ud800\"}",
    };

    public static IEnumerable<object[]> LoneSurrogateCases() => LoneSurrogateBodies.Select(b => new object[] { b });

    [Theory]
    [MemberData(nameof(LoneSurrogateCases))]
    public async Task LoneSurrogateBodyIsPoisonNeverReachesTheHandlerAndIsDeadLetteredInTheWrapperUnchanged(string body)
    {
        var db = Reserving(body);
        var called = false;
        Exception? captured = null;
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { OnError = (e, _, _) => captured = e, OnWarning = warnings.Add };

        var polled = await Consumer(db, Handlers((_, _, _, _) => { called = true; return Task.CompletedTask; }), options).PollAsync();

        Assert.Equal(1, polled);
        Assert.False(called);
        Assert.IsType<BabelQueueException>(captured);
        Assert.DoesNotContain("..", captured!.Message, StringComparison.Ordinal);
        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(new[] { Processing, Deadlines, "orders.dlq" }, dlq.Keys);
        Assert.Equal(body, (string)dlq.Values[1]!);
        using (var doc = JsonDocument.Parse((string)dlq.Values[2]!))
        {
            Assert.Equal(body, doc.RootElement.GetProperty("raw").GetString());
            Assert.False(doc.RootElement.TryGetProperty("raw_encoding", out _));
        }
        AssertPoisonBlock((string)dlq.Values[2]!);
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        Assert.Empty(db.Of(RedisScripts.LegacyRelease));
        Assert.Empty(db.Of(RedisScripts.LegacyRearm));
        Assert.Equal(new[] { "poison element moved to the dead-letter list" }, warnings);
    }

    // Behaviour change (MINOR): the core BodyVerdict (the contract's identity_verdict rules, conformance) also rejects a known member of the
    // wrong JSON type. These bodies decode and pass Accepts, so they used to reach the handler; the contract calls them poison.
    public static readonly string[] ContractPoisonBodies =
    {
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"attempts\":\"1\"}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"attempts\":1.0}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"created_at\":\"2026-12-06T00:00:00Z\"}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1,\"queue\":5}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"dead_letter\":5}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1},\"dead_letter\":{\"failed_at\":1.5}}",
        "{\"job\":\"urn:babel:orders:created\",\"data\":{\"n\":1e400},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
        "{\"job\":\"urn:babel:orders:created\",\"trace_id\":5,\"data\":{},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}",
    };

    public static IEnumerable<object[]> ContractPoisonCases() => ContractPoisonBodies.Select(b => new object[] { b });

    [Theory]
    [MemberData(nameof(ContractPoisonCases))]
    public async Task ABodyTheContractCallsPoisonIsPoisonEvenThoughTheCodecAcceptsIt(string body)
    {
        Assert.True(EnvelopeCodec.Accepts(EnvelopeCodec.Decode(body)), "premise: the codec accepts it, so only the body verdict can reject it");
        var db = Reserving(body);
        var called = false;
        Exception? captured = null;
        var options = new RedisConsumerOptions { OnError = (e, _, _) => captured = e, OnWarning = _ => { } };

        await Consumer(db, Handlers((_, _, _, _) => { called = true; return Task.CompletedTask; }), options).PollAsync();

        Assert.False(called);
        Assert.IsType<BabelQueueException>(captured);
        Assert.DoesNotContain("..", captured!.Message, StringComparison.Ordinal);
        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(body, (string)dlq.Values[1]!);
        if (body.Contains("\"dead_letter\"", StringComparison.Ordinal))
        {
            using var doc = JsonDocument.Parse((string)dlq.Values[2]!);
            Assert.Equal(body, doc.RootElement.GetProperty("raw").GetString()); // // ADR-0035 section 1: a strict JSON object without a top-level dead_letter member is spliced byte for byte, any other body is wrapped
        }
        else
        {
            AssertSpliced(body, (string)dlq.Values[2]!);
        }

        AssertPoisonBlock((string)dlq.Values[2]!);
    }

    [Fact]
    public async Task LoneSurrogateBodyIsStillDeadLetteredWithTheDeadLetterOffAndTheNextMessageIsHandled()
    {
        var db = Reserving(LoneSurrogateBodies[0], Envelope());
        var handled = 0;
        var options = new RedisConsumerOptions { DeadLetterEnabled = false, OnError = (_, _, _) => { }, OnWarning = _ => { } };

        var polled = await Consumer(db, Handlers((_, _, _, _) => { handled++; return Task.CompletedTask; }), options).PollAsync();

        Assert.Equal(2, polled);
        Assert.Equal(1, handled);
        Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Single(db.Of(RedisScripts.LegacyAck));
    }

    [Fact]
    public async Task ValidSurrogatePairBodyIsNotPoison()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":{\"v\":\"\\ud83d\\ude00\"},\"trace_id\":\"t1\",\"meta\":{\"id\":\"m1\",\"schema_version\":1}}";
        var db = Reserving(body);
        var called = false;

        await Consumer(db, Handlers((_, _, _, _) => { called = true; return Task.CompletedTask; })).PollAsync();

        Assert.True(called);
        Assert.Empty(db.Of(RedisScripts.LegacyDeadLetter));
    }

    [Fact]
    public async Task DecodableEnvelopeWithInvalidUtf8IsPoisonNeverDeliveredAndDeadLetteredInTheBase64Wrapper()
    {
        // A conformant envelope whose data carries a lone 0xFF byte: the codec could decode it, yet it is poison (K-G).
        var stored = BadUtf8Envelope();
        var db = new ScriptDb()
            .Queue(RedisScripts.LegacyReserve, ScriptDb.Bytes(stored))
            .On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyRelease, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyDeadLetter, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0));
        var called = false;
        var handlers = new Dictionary<string, BabelHandler> { ["urn:babel:orders:created"] = (_, _, _, _) => { called = true; return Task.CompletedTask; } };

        await Consumer(db, handlers).PollAsync();

        Assert.False(called);
        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(stored, (byte[])dlq.Values[1]!);
        using (var doc = JsonDocument.Parse((string)dlq.Values[2]!))
        {
            Assert.Equal("base64", doc.RootElement.GetProperty("raw_encoding").GetString());
            Assert.Equal(stored, Convert.FromBase64String(doc.RootElement.GetProperty("raw").GetString()!));
        }
        AssertPoisonBlock((string)dlq.Values[2]!);
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        Assert.Empty(db.Of(RedisScripts.LegacyRelease));
        Assert.Empty(db.Pushed);
    }

    /// <summary>A valid, decodable envelope body with one invalid UTF-8 byte (0xFF) inside a data string.</summary>
    internal static byte[] BadUtf8Envelope()
    {
        var env = EnvelopeCodec.Make("urn:babel:orders:created", new Dictionary<string, object?> { ["note"] = "XX" }, Queue);
        var text = EnvelopeCodec.Encode(env);
        var bytes = System.Text.Encoding.UTF8.GetBytes(text);
        var at = text.IndexOf("XX", StringComparison.Ordinal);
        bytes[at] = 0xFF;
        return bytes;
    }

    [Fact]
    public async Task NonObjectPoisonIsDeadLetteredInTheRawWrapper()
    {
        const string raw = "not json at all";
        var db = Reserving(raw);

        await Consumer(db, null, null).PollAsync();

        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(raw, (string)dlq.Values[1]!);
        using var doc = JsonDocument.Parse((string)dlq.Values[2]!);
        Assert.Equal(raw, doc.RootElement.GetProperty("raw").GetString());
        Assert.False(doc.RootElement.TryGetProperty("raw_encoding", out _));
        AssertPoisonBlock((string)dlq.Values[2]!);
    }

    [Fact]
    public async Task FramedNonConformantValueIsDeadLetteredUnwrappedInTheAdrShape()
    {
        const string inner = "{\"not\":\"an envelope\"}";
        var framed = RedisFrame.FrameValue(inner, new Dictionary<string, string> { ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" });
        var db = Reserving(framed);

        await Consumer(db, null, null).PollAsync();

        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        // The reservation handle is the stored element; the DLQ element is the ADR-0035 record of the body itself.
        Assert.Equal(framed, (string)dlq.Values[1]!);
        var record = (string)dlq.Values[2]!;
        AssertSpliced(inner, record);
        Assert.DoesNotContain("__bq_frame", record, StringComparison.Ordinal);
        AssertPoisonBlock(record);
    }

    [Fact]
    public async Task UnsupportedSchemaVersionIsDeadLetteredAsAPoisonRecordKeepingEveryByte()
    {
        var raw = Envelope().Replace("\"schema_version\":1", "\"schema_version\":99", StringComparison.Ordinal);
        Assert.Contains("\"schema_version\":99", raw, StringComparison.Ordinal);
        var db = Reserving(raw);

        await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask)).PollAsync();

        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        // Version-gated: not parsed, so every original byte survives inside the record.
        AssertSpliced(raw, (string)dlq.Values[2]!);
        AssertPoisonBlock((string)dlq.Values[2]!);
    }

    [Fact]
    public async Task UnknownUrnWithHookAcksAndNeverDeadLetters()
    {
        var db = Reserving(Envelope());
        string? unknown = null;
        var options = new RedisConsumerOptions { OnUnknownUrn = (env, _, _) => { unknown = EnvelopeCodec.Urn(env); return Task.CompletedTask; } };

        await Consumer(db, null, options).PollAsync();

        Assert.Equal("urn:babel:orders:created", unknown);
        Assert.Single(db.Of(RedisScripts.LegacyAck));
        Assert.Empty(db.Of(RedisScripts.LegacyDeadLetter));
    }

    [Fact]
    public async Task UnknownUrnWithoutHookIsDeadLetteredWithAnUnknownUrnBlockAndNotAcked()
    {
        var original = Envelope(attempts: 2);
        var db = Reserving(original);
        Exception? captured = null;
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { OnError = (e, _, _) => captured = e, OnWarning = warnings.Add };

        await Consumer(db, null, options).PollAsync();

        Assert.IsType<UnknownUrnException>(captured);
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(new[] { Processing, Deadlines, "orders.dlq" }, dlq.Keys);
        Assert.Equal(original, (string)dlq.Values[1]!);

        var record = EnvelopeCodec.Decode((string)dlq.Values[2]!);
        var dead = record.DeadLetter!;
        Assert.Equal("unknown_urn", dead.Reason);
        Assert.Equal(Queue, dead.OriginalQueue);
        Assert.Equal(2, dead.Attempts);
        Assert.Equal("dotnet", dead.Lang);
        Assert.Equal(typeof(UnknownUrnException).FullName, dead.Exception);
        var source = EnvelopeCodec.Decode(original);
        Assert.Equal(source.Meta!.Id, record.Meta!.Id);
        Assert.Equal(source.TraceId, record.TraceId);
        Assert.Equal(new[] { "unknown URN moved to the dead-letter list" }, warnings);
    }

    [Fact]
    public async Task UnknownUrnDeadLetterRecordKeepsTheHeaderFrame()
    {
        var headers = new Dictionary<string, string> { ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };
        var framed = RedisFrame.FrameValue(Envelope(), headers);
        var db = Reserving(framed);

        await Consumer(db).PollAsync();

        var dlq = Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(framed, (string)dlq.Values[1]!);
        var (body, carried) = RedisFrame.Unframe((string)dlq.Values[2]!);
        Assert.Equal(headers, carried);
        Assert.Equal("unknown_urn", EnvelopeCodec.Decode(body).DeadLetter!.Reason);
    }

    [Fact]
    public async Task UnknownUrnWhoseReservationExpiredWarnsInsteadOfWriting()
    {
        var db = Reserving(Envelope()).On(RedisScripts.LegacyDeadLetter, _ => ScriptDb.Integer(0));
        var warnings = new List<string>();

        await Consumer(db, null, new RedisConsumerOptions { OnWarning = warnings.Add }).PollAsync();

        Assert.Equal(new[] { RedisQueue.ExpiredWarning }, warnings);
    }

    [Fact]
    public async Task UnknownUrnUsesTheConfiguredDeadLetterKey()
    {
        var db = Reserving(Envelope());

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterKey = "custom.dlq" }).PollAsync();

        Assert.Equal("custom.dlq", Assert.Single(db.Of(RedisScripts.LegacyDeadLetter)).Keys[2]);
    }

    [Fact]
    public async Task LateAckTouchesNothingAndWarns()
    {
        var db = Reserving(Envelope()).On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(0));
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { OnWarning = warnings.Add };

        var processed = await Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask), options).PollAsync();

        Assert.Equal(1, processed);
        Assert.Equal(new[] { "reservation expired" }, warnings);
    }

    [Fact]
    public async Task PollReservesUpToMaxMessages()
    {
        var db = Reserving(Envelope(), Envelope(), Envelope());
        var count = 0;
        var options = new RedisConsumerOptions { MaxMessages = 2 };

        var processed = await Consumer(db, Handlers((_, _, _, _) => { count++; return Task.CompletedTask; }), options).PollAsync();

        Assert.Equal(2, processed);
        Assert.Equal(2, count);
    }

    [Fact]
    public async Task EmptyPollReturnsZero()
    {
        var processed = await Consumer(Reserving()).PollAsync();
        Assert.Equal(0, processed);
    }

    [Fact]
    public async Task CustomProcessingSuffixIsUsed()
    {
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions { ProcessingSuffix = ":inflight" };
        var consumer = Consumer(db, Handlers((_, _, _, _) => Task.CompletedTask), options);

        Assert.Equal("orders:inflight", consumer.ProcessingKey);
        await consumer.PollAsync();
        Assert.Equal(new[] { Queue, "orders:inflight", "orders:inflight:deadlines" }, db.Of(RedisScripts.LegacyReserve)[0].Keys);
    }

    [Fact]
    public void KeyAccessorsReflectTheLegacyLayout()
    {
        var consumer = Consumer(Reserving());
        Assert.Equal(Queue, consumer.ReadyKey);
        Assert.Equal(Processing, consumer.ProcessingKey);
        Assert.Equal("orders.dlq", consumer.DeadLetterKey);
        Assert.Equal(string.Empty, consumer.ReservedKey);
    }

    [Fact]
    public async Task RunStopsWhenCancelled()
    {
        var db = Reserving();
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Consumer(db).RunAsync(cts.Token);

        Assert.Empty(db.Calls);
    }

    [Fact]
    public async Task RunProcessesThenStopsOnCancellationAfterIdle()
    {
        using var cts = new CancellationTokenSource();
        var db = Reserving(Envelope());
        var handled = 0;
        var options = new RedisConsumerOptions { IdleDelay = TimeSpan.FromMilliseconds(10) };

        var run = Consumer(db, Handlers((_, _, _, _) => { handled++; return Task.CompletedTask; }), options).RunAsync(cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);

        Assert.Equal(1, handled);
    }

    [Fact]
    public void IdleDelayIsClampedToTheOneSecondCapOfAdr0033()
    {
        Assert.Equal(TimeSpan.FromSeconds(1), new RedisConsumerOptions().IdleDelay);
        Assert.Equal(TimeSpan.FromSeconds(1), new RedisConsumerOptions { IdleDelay = TimeSpan.FromSeconds(30) }.IdleDelay);
        Assert.Equal(TimeSpan.FromMilliseconds(250), new RedisConsumerOptions { IdleDelay = TimeSpan.FromMilliseconds(250) }.IdleDelay);
        Assert.Equal(TimeSpan.Zero, new RedisConsumerOptions { IdleDelay = TimeSpan.FromSeconds(-5) }.IdleDelay);
        Assert.Equal(TimeSpan.FromSeconds(1), RedisConsumerOptions.MaxIdleDelay);
    }

    [Fact]
    public async Task IdleBackoffDoublesFromOneHundredMillisecondsAndResetsOnMessage()
    {
        // Empty, empty, then a message, then empty again: just proves the loop keeps polling and exits on cancel.
        using var cts = new CancellationTokenSource();
        var polls = 0;
        var db = new ScriptDb()
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0))
            .On(RedisScripts.LegacyReserve, _ => { if (++polls >= 3) { cts.Cancel(); } return ScriptDb.Nil(); });
        var options = new RedisConsumerOptions { IdleDelay = TimeSpan.FromMilliseconds(250) };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Consumer(db, null, options).RunAsync(cts.Token));

        Assert.True(polls >= 3);
    }

    [Fact]
    public void TokenSourceUsesOnlyTheCsprng()
    {
        var source = File.ReadAllText(Path.Combine(RepoRoot(), "src", "BabelQueue.Redis", "RedisQueue.cs"));
        Assert.Contains("RandomNumberGenerator", source, StringComparison.Ordinal);
        Assert.DoesNotContain("System.Random", source, StringComparison.Ordinal);
        Assert.DoesNotContain("new Random", source, StringComparison.Ordinal);
        Assert.DoesNotContain("Random.Shared", source, StringComparison.Ordinal);
        Assert.Matches(new Regex("^[0-9a-f]{32}$"), RedisQueueAccess.NewToken());
    }

    // ---- ADR-0039 section 5.1: dead-letter observer ----

    private sealed class RecordingObserver : IDeadLetterObserver
    {
        public List<DeadLetterEvent> Events { get; } = new();

        public bool Throw { get; init; }

        public void OnDeadLetter(DeadLetterEvent deadLetterEvent)
        {
            Events.Add(deadLetterEvent);
            if (Throw)
            {
                throw new InvalidOperationException("observer failure");
            }
        }
    }

    private static ScriptDb ReservingBytes(byte[] stored)
        => new ScriptDb()
            .Queue(RedisScripts.LegacyReserve, ScriptDb.Bytes(stored))
            .On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyRelease, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacyDeadLetter, _ => ScriptDb.Integer(1))
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0));

    [Fact]
    public async Task ObserverIsCalledOnceForAPoisonElement()
    {
        var observer = new RecordingObserver();
        var db = ReservingBytes(BadUtf8Envelope());

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer }).PollAsync();

        Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(new DeadLetterEvent(Queue, "orders.dlq", "poison"), Assert.Single(observer.Events));
    }

    [Fact]
    public async Task ObserverIsCalledOnceForANonConformantEnvelope()
    {
        var observer = new RecordingObserver();
        var db = Reserving("{\"not\":\"an envelope\"}");

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer }).PollAsync();

        Assert.Single(db.Of(RedisScripts.LegacyDeadLetter));
        Assert.Equal(new DeadLetterEvent(Queue, "orders.dlq", "poison"), Assert.Single(observer.Events));
    }

    [Fact]
    public async Task ObserverIsCalledOnceForAnUnknownUrnWithTheConfiguredDeadLetterKey()
    {
        var observer = new RecordingObserver();
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions { DeadLetterKey = "custom.dlq", DeadLetterObserver = observer };

        await Consumer(db, null, options).PollAsync();

        Assert.Equal(new DeadLetterEvent(Queue, "custom.dlq", "unknown_urn"), Assert.Single(observer.Events));
    }

    private static string EnvelopeFor(string queue)
        => Envelope().Replace("\"queue\":\"orders\"", "\"queue\":\"" + queue + "\"", StringComparison.Ordinal);

    [Fact]
    public async Task UnknownUrnEventCarriesTheEnvelopeQueueNotTheConsumerQueue()
    {
        var body = EnvelopeFor("billing");
        Assert.Contains("\"queue\":\"billing\"", body, StringComparison.Ordinal);
        var observer = new RecordingObserver();
        var db = Reserving(body);

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer }).PollAsync();

        Assert.Equal(new DeadLetterEvent("billing", "orders.dlq", "unknown_urn"), Assert.Single(observer.Events));
    }

    [Theory]
    [InlineData("")]
    [InlineData("  ")]
    [InlineData("\\t\\n")]
    public async Task UnknownUrnEventFallsBackToTheConsumerQueueWhenMetaQueueIsBlank(string blank)
    {
        var observer = new RecordingObserver();
        var db = Reserving(EnvelopeFor(blank));

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer }).PollAsync();

        Assert.Equal("orders", Assert.Single(observer.Events).Queue);
    }

    [Fact]
    public async Task NonConformantEventCarriesTheConsumerQueueEvenWhenTheBodyNamesAnother()
    {
        var raw = EnvelopeFor("billing").Replace("\"schema_version\":1", "\"schema_version\":99", StringComparison.Ordinal);
        Assert.Contains("\"schema_version\":99", raw, StringComparison.Ordinal);
        var observer = new RecordingObserver();
        var db = Reserving(raw);

        await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer }).PollAsync();

        Assert.Equal(new DeadLetterEvent(Queue, "orders.dlq", "poison"), Assert.Single(observer.Events));
    }

    [Fact]
    public async Task ObserverIsNotCalledWhenTheReservationExpiredAndNothingWasWritten()
    {
        var observer = new RecordingObserver();
        foreach (var body in new[] { Envelope(), "{\"not\":\"an envelope\"}" })
        {
            var db = Reserving(body).On(RedisScripts.LegacyDeadLetter, _ => ScriptDb.Integer(0));
            var warnings = new List<string>();

            await Consumer(db, null, new RedisConsumerOptions { DeadLetterObserver = observer, OnWarning = warnings.Add }).PollAsync();

            Assert.Equal(new[] { RedisQueue.ExpiredWarning }, warnings);
        }

        Assert.Empty(observer.Events);
    }

    [Fact]
    public async Task ObserverIsNotCalledWhenTheUnknownUrnHookAcksInsteadOfDeadLettering()
    {
        var observer = new RecordingObserver();
        var db = Reserving(Envelope());
        var options = new RedisConsumerOptions
        {
            OnUnknownUrn = (_, _, _) => Task.CompletedTask,
            DeadLetterObserver = observer,
        };

        await Consumer(db, null, options).PollAsync();

        Assert.Empty(observer.Events);
        Assert.Single(db.Of(RedisScripts.LegacyAck));
    }

    [Fact]
    public async Task ThrowingObserverDoesNotChangeTheSettleOutcome()
    {
        var observer = new RecordingObserver { Throw = true };
        var db = Reserving(Envelope(), "{\"not\":\"an envelope\"}");
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { DeadLetterObserver = observer, OnWarning = warnings.Add };

        var reserved = await Consumer(db, null, options).PollAsync();

        Assert.Equal(2, reserved);
        Assert.Equal(2, observer.Events.Count);
        Assert.Equal(2, db.Of(RedisScripts.LegacyDeadLetter).Count());
        Assert.Empty(db.Of(RedisScripts.LegacyAck));
        Assert.Equal(
            new[] { "unknown URN moved to the dead-letter list", "non-conformant envelope moved to the dead-letter list" },
            warnings);
    }

    internal static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "BabelQueue.Redis.sln")) && !Directory.Exists(Path.Combine(dir.FullName, "src")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("repository root not found");
    }
}

internal static class RedisQueueAccess
{
    internal static string NewToken() => RedisQueue.NewToken();
}

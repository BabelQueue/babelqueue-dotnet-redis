using System.Text.Json;
using BabelQueue;
using BabelQueue.Redis;
using StackExchange.Redis;
using Xunit;

namespace BabelQueue.Redis.Tests;

/// <summary>
/// ADR-0044 for the Redis consumer: <see cref="RedisConsumerOptions.MaxTries"/> bounds a failing handler, the dead-letter
/// switch (<see cref="RedisConsumerOptions.DeadLetterEnabled"/>) turns the end of the road into a logged terminal drop, and
/// the legacy layout counts the failed delivery. The live tests run the Lua against a real Redis; the scripted ones only
/// prove which scripts run.
/// </summary>
public sealed class RedisTerminalDropTests : IDisposable
{
    private const string Urn = "urn:babel:orders:created";

    private readonly IDatabase _db = RedisLive.Required || RedisLive.Available ? RedisLive.Database() : null!;
    private readonly string _queue = "bqdrop-" + Guid.NewGuid().ToString("N");
    private double _now = 1_700_000_000.4;

    private Func<double> Clock => () => _now;

    public void Dispose()
    {
        if (_db is null)
        {
            return;
        }

        foreach (var suffix in new[] { "", ":delayed", ":reserved", ":notify", ".dlq", ".dlq:notify", ":processing", ":processing:deadlines" })
        {
            _db.KeyDelete("queues:" + _queue + suffix);
            _db.KeyDelete(_queue + suffix);
        }
    }

    private static Dictionary<string, BabelHandler> Failing(List<int>? attempts = null)
        => new()
        {
            [Urn] = (env, _, _, _) =>
            {
                attempts?.Add(env.Attempts);
                throw new InvalidOperationException("boom");
            },
        };

    private RedisConsumer Consumer(RedisLayout layout, Dictionary<string, BabelHandler> handlers, Action<RedisConsumerOptions>? tweak = null)
    {
        var options = new RedisConsumerOptions { Layout = layout, OnError = (_, _, _) => { } };
        tweak?.Invoke(options);
        return new RedisConsumer(_db, _queue, handlers, options, Clock);
    }

    private static string Body(int attempts = 0, string extra = "")
    {
        var env = EnvelopeCodec.Make(Urn, new Dictionary<string, object?> { ["order_id"] = 7 }, "orders");
        var json = EnvelopeCodec.Encode(env with { Attempts = attempts });
        return extra.Length == 0 ? json : json[..^1] + "," + extra + "}";
    }

    private string DlqKey(RedisLayout layout) => layout == RedisLayout.Zset ? "queues:" + _queue + ".dlq" : _queue + ".dlq";

    private string ReadyKey(RedisLayout layout) => layout == RedisLayout.Zset ? "queues:" + _queue : _queue;

    private Task PushAsync(RedisLayout layout, string body)
        => layout == RedisLayout.Zset
            ? new RedisPublisher(_db, _queue, new RedisPublisherOptions { Layout = RedisLayout.Zset }, Clock).PublishEnvelopeAsync(EnvelopeCodec.Decode(body))
            : _db.ListRightPushAsync(ReadyKey(layout), body);

    private async Task<long> NothingLeftAsync(RedisLayout layout)
    {
        var p = layout == RedisLayout.Zset ? "queues:" + _queue : _queue;
        var held = layout == RedisLayout.Zset
            ? await _db.SortedSetLengthAsync(p + ":reserved") + await _db.SortedSetLengthAsync(p + ":delayed")
            : await _db.ListLengthAsync(p + ":processing") + await _db.SortedSetLengthAsync(p + ":processing:deadlines");
        return held + await _db.ListLengthAsync(p);
    }

    // ------------------------------------------------------------------ options

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void MaxTriesBelowOneIsAConfigurationError(int maxTries)
        => Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RedisConsumer(new ScriptDb().Object, "orders", new Dictionary<string, BabelHandler>(), new RedisConsumerOptions { MaxTries = maxTries }));

    [Fact]
    public void DefaultsKeepTheDeadLetterOnAndThreeTries()
    {
        var options = new RedisConsumerOptions();
        Assert.True(options.DeadLetterEnabled);
        Assert.Equal(3, options.MaxTries);
    }

    // ------------------------------------------------------------------ live: bounded retry

    [LiveTheory]
    [InlineData(RedisLayout.Zset, RedisFailureAction.Leave)]
    [InlineData(RedisLayout.Zset, RedisFailureAction.Release)]
    [InlineData(RedisLayout.Legacy, RedisFailureAction.Leave)]
    [InlineData(RedisLayout.Legacy, RedisFailureAction.Release)]
    public async Task AFailingHandlerIsDeadLetteredAfterMaxTriesDeliveries(RedisLayout layout, RedisFailureAction action)
    {
        await PushAsync(layout, Body());
        var seen = new List<int>();
        var observed = new List<DeadLetterEvent>();
        var consumer = Consumer(layout, Failing(seen), o =>
        {
            o.OnHandlerFailure = action;
            o.RetryAfter = TimeSpan.FromSeconds(60);
            o.DeadLetterObserver = new CollectingObserver(observed);
        });

        for (var i = 0; i < 10 && await _db.ListLengthAsync(DlqKey(layout)) == 0; i++)
        {
            _now += 100;
            await consumer.PollAsync();
        }

        // Three deliveries, the handler told 1, 2, 3 on the zset layout and 0, 1, 2 on the legacy one (stored attempts).
        Assert.Equal(layout == RedisLayout.Zset ? new[] { 1, 2, 3 } : new[] { 0, 1, 2 }, seen);
        var record = Assert.Single(await _db.ListRangeAsync(DlqKey(layout)));
        using var doc = JsonDocument.Parse((string)record!);
        var block = doc.RootElement.GetProperty("dead_letter");
        Assert.Equal("failed", block.GetProperty("reason").GetString());
        Assert.Equal(3, block.GetProperty("attempts").GetInt32());
        Assert.Equal("boom", block.GetProperty("error").GetString());
        Assert.Equal(0, await NothingLeftAsync(layout));
        Assert.Equal("failed", Assert.Single(observed).Reason);
    }

    [LiveTheory]
    [InlineData(RedisLayout.Zset)]
    [InlineData(RedisLayout.Legacy)]
    public async Task WithTheDeadLetterOffAnExhaustedMessageIsOneLoggedDropAndNothingIsWritten(RedisLayout layout)
    {
        var body = Body();
        var envelope = EnvelopeCodec.Decode(body);
        await PushAsync(layout, body);
        var warnings = new List<string>();
        var consumer = Consumer(layout, Failing(), o =>
        {
            o.DeadLetterEnabled = false;
            o.MaxTries = 2;
            o.RetryAfter = TimeSpan.FromSeconds(60);
            o.OnWarning = warnings.Add;
        });

        for (var i = 0; i < 6; i++)
        {
            _now += 100;
            await consumer.PollAsync();
        }

        var record = Assert.Single(warnings);
        Assert.Contains("reason=exhausted ", record, StringComparison.Ordinal);
        Assert.Contains("meta_id=" + envelope.Meta!.Id, record, StringComparison.Ordinal);
        Assert.Contains("trace_id=" + envelope.TraceId, record, StringComparison.Ordinal);
        Assert.Contains("queue=" + _queue, record, StringComparison.Ordinal);
        Assert.Contains("attempts=2", record, StringComparison.Ordinal);
        Assert.Equal(0, await _db.ListLengthAsync(DlqKey(layout)));
        Assert.Equal(0, await NothingLeftAsync(layout));
    }

    [LiveTheory]
    [InlineData(RedisLayout.Zset)]
    [InlineData(RedisLayout.Legacy)]
    public async Task WithTheDeadLetterOffAnUnmappedUrnIsOneLoggedDropWithTheDeadLetterDisabledReason(RedisLayout layout)
    {
        await PushAsync(layout, Body());
        var warnings = new List<string>();
        var consumer = Consumer(layout, new Dictionary<string, BabelHandler>(), o => { o.DeadLetterEnabled = false; o.OnWarning = warnings.Add; });

        Assert.Equal(1, await consumer.PollAsync());

        Assert.Contains("reason=dead_letter_disabled ", Assert.Single(warnings), StringComparison.Ordinal);
        Assert.Equal(0, await _db.ListLengthAsync(DlqKey(layout)));
        Assert.Equal(0, await NothingLeftAsync(layout));
    }

    [LiveTheory]
    [InlineData(RedisLayout.Zset)]
    [InlineData(RedisLayout.Legacy)]
    public async Task APoisonElementIsStillDeadLetteredWithTheDeadLetterOff(RedisLayout layout)
    {
        await _db.ListRightPushAsync(ReadyKey(layout), "not json at all");
        if (layout == RedisLayout.Zset)
        {
            await _db.ListRightPushAsync("queues:" + _queue + ":notify", "1");
        }

        var warnings = new List<string>();
        var consumer = Consumer(layout, Failing(), o => { o.DeadLetterEnabled = false; o.OnWarning = warnings.Add; });

        Assert.Equal(1, await consumer.PollAsync());

        Assert.Equal(1, await _db.ListLengthAsync(DlqKey(layout)));
        Assert.DoesNotContain(warnings, w => w.Contains("terminal drop", StringComparison.Ordinal));
        Assert.Equal(0, await NothingLeftAsync(layout));
    }

    [LiveTheory]
    [InlineData(RedisLayout.Zset, true)]
    [InlineData(RedisLayout.Zset, false)]
    [InlineData(RedisLayout.Legacy, true)]
    [InlineData(RedisLayout.Legacy, false)]
    public async Task ALoneSurrogateBodyIsPoisonDeadLetteredUnchangedInEveryConfigurationAndTheLoopSurvives(RedisLayout layout, bool deadLetterEnabled)
    {
        // ADR-0045 (QA S1/S2): System.Text.Json cannot materialise a lone surrogate escape; Decode used to throw out of PollAsync
        // and strand the reservation. The next message in the queue must still be handled.
        foreach (var body in RedisConsumerTests.LoneSurrogateBodies)
        {
            await _db.ListRightPushAsync(ReadyKey(layout), body);
            if (layout == RedisLayout.Zset)
            {
                await _db.ListRightPushAsync("queues:" + _queue + ":notify", "1");
            }

            var handled = 0;
            var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _, _) => { handled++; return Task.CompletedTask; } };
            var consumer = Consumer(layout, handlers, o => o.DeadLetterEnabled = deadLetterEnabled);

            Assert.Equal(1, await consumer.PollAsync());

            Assert.Equal(0, handled);
            var record = Assert.Single(await _db.ListRangeAsync(DlqKey(layout)));
            using (var doc = System.Text.Json.JsonDocument.Parse((string)record!))
            {
                Assert.Equal(body, doc.RootElement.GetProperty("raw").GetString());
                Assert.False(doc.RootElement.TryGetProperty("raw_encoding", out _));
                Assert.Equal("poison", doc.RootElement.GetProperty("dead_letter").GetProperty("reason").GetString());
            }

            Assert.Equal(0, await NothingLeftAsync(layout));
            await _db.KeyDeleteAsync(DlqKey(layout));
        }

        await PushAsync(layout, Body());
        var after = 0;
        var next = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _, _) => { after++; return Task.CompletedTask; } };
        Assert.Equal(1, await Consumer(layout, next, o => o.DeadLetterEnabled = deadLetterEnabled).PollAsync());
        Assert.Equal(1, after);
    }

    [LiveFact]
    public async Task LegacyReleaseWithoutARetryAfterKeepsTheHeaderFrameAndTheUnknownKeysAndOnlyRaisesAttempts()
    {
        var body = Body(extra: "\"x_ext\":{\"a\":1}");
        var headers = new Dictionary<string, string> { ["traceparent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" };
        await _db.ListRightPushAsync(_queue, RedisFrame.FrameValue(body, headers));
        var consumer = Consumer(RedisLayout.Legacy, Failing(), o => { o.OnHandlerFailure = RedisFailureAction.Release; o.RetryAfter = null; o.MaxMessages = 1; });

        Assert.Equal(1, await consumer.PollAsync());

        var (back, backHeaders) = RedisFrame.Unframe((string)(await _db.ListGetByIndexAsync(_queue, 0))!);
        Assert.Equal(RedisReleaseBody.Build(body), back);
        Assert.Equal(headers, backHeaders);
        Assert.Equal(0, await _db.ListLengthAsync(_queue + ":processing"));
    }

    [LiveTheory]
    [InlineData(RedisFailureAction.Leave)]
    [InlineData(RedisFailureAction.Release)]
    public async Task LegacyTransientFailureDoesNotUseUpItsTriesWithinMilliseconds(RedisFailureAction action)
    {
        var body = Body(extra: "\"x_ext\":{\"a\":1}");
        var headers = new Dictionary<string, string> { ["traceparent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" };
        await _db.ListRightPushAsync(_queue, RedisFrame.FrameValue(body, headers));
        var seen = new List<int>();
        var consumer = Consumer(RedisLayout.Legacy, Failing(seen), o => { o.OnHandlerFailure = action; o.RetryAfter = TimeSpan.FromSeconds(60); });

        // Polling again and again at the same instant: the retry is held until the deadline, the handler runs once.
        for (var i = 0; i < 5; i++)
        {
            await consumer.PollAsync();
        }

        Assert.Equal(new[] { 0 }, seen);
        Assert.Equal(0, await _db.ListLengthAsync(_queue));
        var held = Assert.Single(await _db.ListRangeAsync(_queue + ":processing"));
        var (heldBody, heldHeaders) = RedisFrame.Unframe((string)held!);
        Assert.Equal(RedisReleaseBody.Build(body), heldBody);
        Assert.Equal(headers, heldHeaders);

        // After the deadline the next delivery carries the counted attempt.
        _now += 61;
        await consumer.PollAsync();
        Assert.Equal(new[] { 0, 1 }, seen);
    }

    [LiveFact]
    public async Task LegacyRetryDeadlineIsMeasuredFromTheFailureNotFromTheReserve()
    {
        // Regression (rearm rule): a handler that fails late in its lease must not be retried a second later. Reserved at t0 with
        // retry_after 90, the handler fails at t0 + 89: the retry waits until (failure time) + 90, not until t0 + 90.
        await _db.ListRightPushAsync(_queue, Body());
        var seen = new List<int>();
        var handlers = new Dictionary<string, BabelHandler>
        {
            [Urn] = (env, _, _, _) =>
            {
                seen.Add(env.Attempts);
                _now += 89;
                throw new InvalidOperationException("late");
            },
        };
        var consumer = Consumer(RedisLayout.Legacy, handlers, o => o.RetryAfter = TimeSpan.FromSeconds(90));
        var reservedAt = _now;

        Assert.Equal(1, await consumer.PollAsync());

        var deadline = Assert.Single(await _db.SortedSetRangeByRankWithScoresAsync(_queue + ":processing:deadlines"));
        Assert.Equal(Math.Floor(_now) + 90, deadline.Score);
        Assert.True(deadline.Score > Math.Floor(reservedAt) + 90 + 80);

        // One second after the original lease would have run out, nothing is redelivered; after the new deadline it is.
        _now = reservedAt + 91;
        Assert.Equal(0, await consumer.PollAsync());
        Assert.Equal(new[] { 0 }, seen);
        _now = reservedAt + 89 + 91;
        Assert.Equal(1, await consumer.PollAsync());
        Assert.Equal(new[] { 0, 1 }, seen);
    }

    [LiveTheory]
    [InlineData(RedisFailureAction.Leave)]
    [InlineData(RedisFailureAction.Release)]
    public async Task LegacyReleaseDelayRearmsTheReservationForThatLongWhateverTheAction(RedisFailureAction action)
    {
        await _db.ListRightPushAsync(_queue, Body());
        var seen = new List<int>();
        var consumer = Consumer(RedisLayout.Legacy, Failing(seen), o =>
        {
            o.OnHandlerFailure = action;
            o.RetryAfter = TimeSpan.FromSeconds(90);
            o.ReleaseDelay = TimeSpan.FromSeconds(5);
        });

        await consumer.PollAsync();
        var deadline = Assert.Single(await _db.SortedSetRangeByRankWithScoresAsync(_queue + ":processing:deadlines"));
        Assert.Equal(Math.Floor(_now) + 5, deadline.Score);

        _now += 3;
        Assert.Equal(0, await consumer.PollAsync());
        _now += 3;
        Assert.Equal(1, await consumer.PollAsync());
        Assert.Equal(new[] { 0, 1 }, seen);
    }

    [LiveTheory]
    [InlineData(RedisFailureAction.Leave)]
    [InlineData(RedisFailureAction.Release)]
    public async Task LegacyWithoutRetryAfterAndWithoutADelayReturnsTheCountedBodyToReadyAtOnce(RedisFailureAction action)
    {
        await _db.ListRightPushAsync(_queue, Body());
        var seen = new List<int>();
        var consumer = Consumer(RedisLayout.Legacy, Failing(seen), o => { o.OnHandlerFailure = action; o.RetryAfter = null; o.MaxMessages = 1; });

        await consumer.PollAsync();

        // Not parked on +inf: the attempts + 1 body is on the ready list, nothing is held.
        Assert.Equal(0, await _db.ListLengthAsync(_queue + ":processing"));
        Assert.Equal(0, await _db.SortedSetLengthAsync(_queue + ":processing:deadlines"));
        Assert.Equal(1, EnvelopeCodec.Decode((string)(await _db.ListGetByIndexAsync(_queue, 0))!).Attempts);
    }

    [LiveFact]
    public async Task LegacyZeroBackoffFallsThroughToRetryAfterAgainstARealRedis()
    {
        await _db.ListRightPushAsync(_queue, Body());
        var seen = new List<int>();
        var consumer = Consumer(RedisLayout.Legacy, Failing(seen), o =>
        {
            o.RetryBackoff = new RetryBackoffPolicy(retryBackoff: 0);
            o.RetryAfter = TimeSpan.FromSeconds(45);
        });

        await consumer.PollAsync();

        Assert.Equal(Math.Floor(_now) + 45, Assert.Single(await _db.SortedSetRangeByRankWithScoresAsync(_queue + ":processing:deadlines")).Score);
        Assert.Equal(0, await consumer.PollAsync());
        Assert.Equal(new[] { 0 }, seen);
    }

    [LiveFact]
    public async Task LegacyRearmReplacesTheDeadlineMemberWithTheNewTokenAndBody()
    {
        await _db.ListRightPushAsync(_queue, Body());
        var consumer = Consumer(RedisLayout.Legacy, Failing(), o => o.RetryAfter = TimeSpan.FromSeconds(60));

        Assert.Equal(1, await consumer.PollAsync());

        var held = Assert.Single(await _db.ListRangeAsync(_queue + ":processing"));
        Assert.Equal(1, EnvelopeCodec.Decode((string)held!).Attempts);
        var deadline = Assert.Single(await _db.SortedSetRangeByRankWithScoresAsync(_queue + ":processing:deadlines"));
        // The rearm writes a fresh token (a new reservation identity for the retained element); broker-bindings 1.7 allows it.
        var member = (string)deadline.Element!;
        Assert.Matches("^[0-9a-f]{32}:", member);
        Assert.EndsWith(":" + (string)held!, member, StringComparison.Ordinal);
        Assert.Equal(Math.Floor(_now) + 60, deadline.Score);
        Assert.Equal(0, await _db.ListLengthAsync(_queue));
    }

    [LiveFact]
    public async Task LegacyBodyWithoutAnAttemptsKeyIsStillCountedOnRetry()
    {
        var body = "{\"job\":\"" + Urn + "\",\"trace_id\":\"t-1\",\"data\":{},\"meta\":{\"id\":\"m-1\",\"queue\":\"orders\",\"lang\":\"php\",\"schema_version\":1,\"created_at\":1}}";
        await _db.ListRightPushAsync(_queue, body);
        var consumer = Consumer(RedisLayout.Legacy, Failing(), o => { o.OnHandlerFailure = RedisFailureAction.Release; o.RetryAfter = null; o.MaxMessages = 1; });

        Assert.Equal(1, await consumer.PollAsync());

        Assert.Equal(1, EnvelopeCodec.Decode((string)(await _db.ListGetByIndexAsync(_queue, 0))!).Attempts);
    }

    // ------------------------------------------------------------------ scripted

    [Fact]
    public async Task AnExpiredReservationIsNotDroppedAndOnlyTheExpiredWarningIsRaised()
    {
        var db = new ScriptDb()
            .Queue(RedisScripts.LegacyReserve, ScriptDb.Text(Body(attempts: 2)))
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0))
            .On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(0));
        var warnings = new List<string>();
        var options = new RedisConsumerOptions { DeadLetterEnabled = false, OnWarning = warnings.Add, OnError = (_, _, _) => { } };

        await new RedisConsumer(db.Object, "orders", new Dictionary<string, BabelHandler> { [Urn] = (_, _, _, _) => throw new InvalidOperationException("boom") }, options, () => 1000.7).PollAsync();

        Assert.Equal(new[] { "reservation expired" }, warnings);
        Assert.Empty(db.Of(RedisScripts.LegacyDeadLetter));
    }

    [Fact]
    public async Task WithoutAnOnWarningHookTheDropIsStillWrittenToStandardError()
    {
        var db = new ScriptDb()
            .Queue(RedisScripts.LegacyReserve, ScriptDb.Text(Body(attempts: 2)))
            .On(RedisScripts.LegacySweep, _ => ScriptDb.Integer(0))
            .On(RedisScripts.LegacyAck, _ => ScriptDb.Integer(1));
        var options = new RedisConsumerOptions { DeadLetterEnabled = false, OnError = (_, _, _) => { } };
        var original = Console.Error;
        using var captured = new StringWriter();
        Console.SetError(captured);
        try
        {
            await new RedisConsumer(db.Object, "orders", new Dictionary<string, BabelHandler> { [Urn] = (_, _, _, _) => throw new InvalidOperationException("boom") }, options, () => 1000.7).PollAsync();
        }
        finally
        {
            Console.SetError(original);
        }

        Assert.Contains("reason=exhausted ", captured.ToString(), StringComparison.Ordinal);
        Assert.Single(db.Of(RedisScripts.LegacyAck));
    }

    private sealed class CollectingObserver : IDeadLetterObserver
    {
        private readonly List<DeadLetterEvent> _events;

        public CollectingObserver(List<DeadLetterEvent> events) => _events = events;

        public void OnDeadLetter(DeadLetterEvent deadLetterEvent) => _events.Add(deadLetterEvent);
    }
}

using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using StackExchange.Redis;

namespace BabelQueue.Redis;

/// <summary>
/// Drains one Redis queue with a crash-safe reservation (broker-bindings §1, ADR-0033), then decodes,
/// validates, routes each message to the handler registered for its URN and acks it on success.
/// </summary>
/// <remarks>
/// <para>
/// <b>Legacy layout</b> (<see cref="RedisLayout.Legacy"/>, the default, key names unchanged): the head of
/// <c>&lt;queue&gt;</c> is moved onto <c>&lt;queue&gt;:processing</c> and a deadline member
/// <c>&lt;token&gt;:&lt;raw&gt;</c> (128-bit CSPRNG token, 32 lowercase hex) is scored
/// <c>floor(now) + retry_after</c> on <c>&lt;queue&gt;:processing:deadlines</c>. Before every reserve a sweep
/// returns expired reservations to the ready list byte for byte (attempts not incremented), so a crashed
/// worker's message is not stranded. Ack / release / dead-letter act only while the deadline member still
/// exists; a late ack on an expired reservation touches nothing and raises a "reservation expired" warning.
/// </para>
/// <para>
/// <b>Zset layout</b> (<see cref="RedisLayout.Zset"/>, opt-in): Laravel's sorted-set layout
/// (<c>queues:&lt;name&gt;</c>, <c>:delayed</c>, <c>:reserved</c>, <c>:notify</c>). Every reserve first migrates
/// due <c>:delayed</c> and <c>:reserved</c> members, then runs Laravel's pop script (attempts + 1, deadline
/// <c>floor(now) + retry_after</c>). An element the script cannot parse is dead-lettered as poison. A handler
/// that throws leaves the message reserved (default) or releases it (<see cref="RedisFailureAction.Release"/>).
/// Header frames are not carried on this layout (the <c>__bq_frame</c> key is forbidden there).
/// </para>
/// <para>
/// A non-conformant envelope (raw element) and an unmapped URN with no <see cref="RedisConsumerOptions.OnUnknownUrn"/>
/// hook (the envelope plus a <c>dead_letter</c> block, <c>reason: unknown_urn</c>) are moved to the dead-letter list
/// and their reservation is acked in the same script.
/// </para>
/// <para>
/// The loop never stops on a bad message — observe it via the option hooks. A handler that keeps failing is
/// bounded by <see cref="RedisConsumerOptions.MaxTries"/> (default 3, ADR-0044): the failing delivery that reaches it is
/// dead-lettered (<c>reason: failed</c>) or, with <see cref="RedisConsumerOptions.DeadLetterEnabled"/> off, dropped with
/// one warning. An unmapped URN with no hook is dead-lettered, or dropped with a warning when the dead-letter list is off.
/// </para>
/// </remarks>
public sealed class RedisConsumer
{
    private const int InitialIdleMilliseconds = 100;

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly JsonWriterOptions PoisonWriterOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        Indented = false,
    };

    private readonly string _queue;
    private readonly RedisQueue _engine;
    private readonly IReadOnlyDictionary<string, BabelHandler> _handlers;
    private readonly RedisConsumerOptions _options;

    public RedisConsumer(
        IDatabase database,
        string queue,
        IReadOnlyDictionary<string, BabelHandler> handlers,
        RedisConsumerOptions? options = null)
        : this(database, queue, handlers, options, clock: null)
    {
    }

    internal RedisConsumer(
        IDatabase database,
        string queue,
        IReadOnlyDictionary<string, BabelHandler> handlers,
        RedisConsumerOptions? options,
        Func<double>? clock)
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentException.ThrowIfNullOrEmpty(queue);
        ArgumentNullException.ThrowIfNull(handlers);
        _queue = queue;
        _handlers = handlers;
        _options = options ?? new RedisConsumerOptions();
        if (_options.MaxTries < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(options), _options.MaxTries, "MaxTries must be at least 1.");
        }

        _engine = new RedisQueue(
            database,
            queue,
            _options.Layout,
            _options.KeyPrefix,
            _options.ProcessingSuffix,
            _options.RetryAfter,
            _options.MigrationBatchSize,
            clock ?? ClockOf(_options.Clock),
            _options.DeadLetterKey);
    }

    /// <summary>The legacy processing (reservation) list key; empty on the zset layout (see <see cref="ReservedKey"/>).</summary>
    public string ProcessingKey => _engine.Processing;

    /// <summary>The ready list key.</summary>
    public string ReadyKey => _engine.Ready;

    /// <summary>The zset <c>:reserved</c> sorted-set key; empty on the legacy layout.</summary>
    public string ReservedKey => _engine.Reserved;

    /// <summary>The dead-letter list key poison messages are written to.</summary>
    public string DeadLetterKey => _engine.DeadLetter;

    internal static Func<double>? ClockOf(Func<DateTimeOffset>? clock)
        => clock is null ? null : () => clock().ToUnixTimeMilliseconds() / 1000.0;

    /// <summary>
    /// Reserve up to <see cref="RedisConsumerOptions.MaxMessages"/> messages, route each, and
    /// ack the ones handled. Returns how many were reserved (0 when the queue was empty).
    /// </summary>
    public async Task<int> PollAsync(CancellationToken cancellationToken = default)
    {
        var reserved = 0;
        for (var i = 0; i < _options.MaxMessages; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var reservation = await _engine.ReserveAsync().ConfigureAwait(false);
            if (reservation is null)
            {
                break;
            }

            reserved++;
            await HandleAsync(reservation, cancellationToken).ConfigureAwait(false);
        }

        return reserved;
    }

    /// <summary>
    /// Poll until <paramref name="cancellationToken"/> is cancelled. Between empty polls it sleeps 100 ms,
    /// doubling up to <see cref="RedisConsumerOptions.IdleDelay"/>, and resets when a message arrives.
    /// </summary>
    public async Task RunAsync(CancellationToken cancellationToken = default)
    {
        var cap = _options.IdleDelay;
        var wait = cap < TimeSpan.FromMilliseconds(InitialIdleMilliseconds) ? cap : TimeSpan.FromMilliseconds(InitialIdleMilliseconds);
        while (!cancellationToken.IsCancellationRequested)
        {
            var reserved = await PollAsync(cancellationToken).ConfigureAwait(false);
            if (reserved > 0)
            {
                wait = cap < TimeSpan.FromMilliseconds(InitialIdleMilliseconds) ? cap : TimeSpan.FromMilliseconds(InitialIdleMilliseconds);
                continue;
            }

            if (wait > TimeSpan.Zero)
            {
                await Task.Delay(wait, cancellationToken).ConfigureAwait(false);
                wait = wait + wait > cap ? cap : wait + wait;
            }
        }
    }

    /// <summary>Routes one reservation (the code a worker runs after the reserve); internal so the conformance runner drives the real path.</summary>
    internal async Task HandleAsync(RedisReservation reservation, CancellationToken cancellationToken)
    {
        if (reservation.IsPoison)
        {
            await DeadLetterPoisonAsync(reservation).ConfigureAwait(false);
            return;
        }

        // Legacy: the reserved value may be a header frame (ADR-0028) — unframe it so the handler sees
        // the §1.2 envelope body. Zset: the element is the bare body; framing is forbidden (A3).
        string body;
        IReadOnlyDictionary<string, string> headers;
        if (_engine.Layout == RedisLayout.Legacy)
        {
            (body, headers) = RedisFrame.Unframe(reservation.HandlerBody.ToString());
        }
        else
        {
            body = reservation.HandlerBody.ToString();
            headers = new Dictionary<string, string>();
        }

        Envelope envelope;
        try
        {
            envelope = EnvelopeCodec.Decode(body);
        }
        catch (InvalidOperationException error)
        {
            // ADR-0045: System.Text.Json cannot materialise a lone UTF-16 surrogate escape (e.g. "\ud800") in a string Decode reads and
            // lets the exception escape, which would end the consume loop with the reservation still held.
            await DeadLetterRejectedBodyAsync(
                reservation,
                body,
                new BabelQueueException(RejectedBodyMessage("a string holds a lone UTF-16 surrogate escape"), error)).ConfigureAwait(false);
            return;
        }

        if (_engine.Layout == RedisLayout.Zset)
        {
            envelope = envelope with { Attempts = reservation.Attempts };
        }

        if (!EnvelopeCodec.Accepts(envelope))
        {
            _options.OnError?.Invoke(
                new BabelQueueException("Rejected a non-conformant BabelQueue envelope from Redis."),
                envelope, body);

            // Never best-effort re-encoded (an unsupported schema is not parsed): the body's bytes go to the
            // dead-letter list unchanged inside the ADR-0035 record — the same record a poison element gets.
            await DeadLetterAsync(
                reservation,
                PoisonRecordFor(reservation, Encoding.UTF8.GetBytes(body)),
                "non-conformant envelope moved to the dead-letter list",
                "poison",
                string.Empty).ConfigureAwait(false);
            return;
        }

        // ADR-0045 decision 1: a lone surrogate escape ANYWHERE in the body is poison, also where Decode does not read it (an unknown
        // or forbidden member, a `urn` alias next to a `job`). The core's body verdict reads every string and member name; it is
        // consulted only for a body Decode accepted, as every other poison body was already rejected above.
        if (BodyVerdict.Classify(body) is { IsPoison: true } verdict)
        {
            await DeadLetterRejectedBodyAsync(
                reservation,
                body,
                new BabelQueueException(RejectedBodyMessage(verdict.Cause ?? "poison body")),
                envelope).ConfigureAwait(false);
            return;
        }

        var urn = EnvelopeCodec.Urn(envelope);
        if (!_handlers.TryGetValue(urn, out var handler))
        {
            if (_options.OnUnknownUrn is not null)
            {
                await _options.OnUnknownUrn(envelope, body, cancellationToken).ConfigureAwait(false);
                await AckAsync(reservation).ConfigureAwait(false);
            }
            else
            {
                var error = new UnknownUrnException(urn);
                _options.OnError?.Invoke(error, envelope, body);

                if (!_options.DeadLetterEnabled)
                {
                    // ADR-0044 decision 6: the fixed dead_letter strategy with the dead-letter list off is a terminal drop.
                    await DropAsync(reservation, "dead_letter_disabled", envelope, CountedAttempts(reservation, envelope)).ConfigureAwait(false);
                    return;
                }

                // error-handling.md section 6: an unroutable message is dead-lettered (reason unknown_urn), not
                // left to lapse and redeliver forever.
                await DeadLetterAsync(
                    reservation,
                    UnknownUrnRecord(envelope, headers, error, reservation),
                    "unknown URN moved to the dead-letter list",
                    "unknown_urn",
                    envelope.Meta?.Queue ?? string.Empty).ConfigureAwait(false);
            }

            return;
        }

        try
        {
            await handler(envelope, body, headers, cancellationToken).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // The consume loop must survive any handler exception.
        catch (Exception error)
#pragma warning restore CA1031
        {
            _options.OnError?.Invoke(error, envelope, body);
            await HandlerFailedAsync(reservation, envelope, body, headers, error).ConfigureAwait(false);
            return;
        }

        await AckAsync(reservation).ConfigureAwait(false);
    }

    /// <summary>
    /// The counted attempt of a delivery (ADR-0036 decision 8): the stored <c>attempts</c> + 1. The zset reserve script already
    /// added the one (<see cref="RedisReservation.Attempts"/>); a legacy reserve does not touch the body.
    /// </summary>
    private int CountedAttempts(RedisReservation reservation, Envelope envelope)
        => _engine.Layout == RedisLayout.Zset ? reservation.Attempts : envelope.Attempts + 1;

    /// <summary>
    /// A handler threw (ADR-0044 decision 3). At <see cref="RedisConsumerOptions.MaxTries"/> the message ends: dead-lettered
    /// (<c>reason: failed</c>), or a terminal drop (<c>exhausted</c>) with the dead-letter list off. Below it the configured
    /// <see cref="RedisFailureAction"/> applies; on the legacy layout the retry is counted (<c>attempts + 1</c>) and delayed
    /// (the reservation is re-armed with a new deadline, see <see cref="RetryDelay"/>).
    /// </summary>
    private async Task HandlerFailedAsync(
        RedisReservation reservation,
        Envelope envelope,
        string body,
        IReadOnlyDictionary<string, string> headers,
        Exception error)
    {
        var counted = CountedAttempts(reservation, envelope);
        if (counted >= _options.MaxTries)
        {
            if (!_options.DeadLetterEnabled)
            {
                await DropAsync(reservation, "exhausted", envelope, counted).ConfigureAwait(false);
                return;
            }

            await DeadLetterAsync(
                reservation,
                FailedRecord(envelope, headers, error, reservation, counted),
                "exhausted message moved to the dead-letter list",
                "failed",
                envelope.Meta?.Queue ?? string.Empty).ConfigureAwait(false);
            return;
        }

        var delay = RetryDelay(counted);
        if (_engine.Layout == RedisLayout.Legacy)
        {
            // Legacy has no delayed set (broker-bindings 1.7 "A failed handler: counted and delayed"): the reservation is
            // re-armed with attempts + 1 and a new deadline floor(now) + delay, for Leave and Release alike. Without any
            // delay (RetryAfter = null, no ReleaseDelay, no backoff) the counted body goes straight back to ready; the
            // element is never parked on +inf and never returned unchanged.
            var retry = RetryBody(envelope, body, headers);
            var done = delay > TimeSpan.Zero
                ? await _engine.RearmAsync(reservation, retry, delay).ConfigureAwait(false)
                : await _engine.ReleaseAsync(reservation, TimeSpan.Zero, retry).ConfigureAwait(false);
            if (!done)
            {
                _options.OnWarning?.Invoke(RedisQueue.ExpiredWarning);
            }

            return;
        }

        // Zset + Release: parked on :delayed at the delay (attempts + 1). Zset + Leave: the element stays reserved (its
        // :reserved member already carries attempts + 1) and is recovered after RetryAfter.
        if (_options.OnHandlerFailure == RedisFailureAction.Release
            && !await _engine.ReleaseAsync(reservation, delay).ConfigureAwait(false))
        {
            _options.OnWarning?.Invoke(RedisQueue.ExpiredWarning);
        }
    }

    /// <summary>
    /// The wait before a failed delivery below the cap is tried again: <see cref="RedisConsumerOptions.ReleaseDelay"/> when
    /// positive, else the configured <see cref="RedisConsumerOptions.RetryBackoff"/> <c>d(n)</c> for the counted attempt when that is
    /// positive, else on the legacy layout <see cref="RedisConsumerOptions.RetryAfter"/> when positive, else zero. The first
    /// positive value wins; a zero, unset or non-finite step is skipped, so a backoff that yields 0 still falls through to
    /// <c>RetryAfter</c>.
    /// </summary>
    private TimeSpan RetryDelay(int counted)
    {
        // First positive value wins; a zero (or unset, or non-finite) step is skipped (broker-bindings 1.7).
        var seconds = Positive(_options.ReleaseDelay.TotalSeconds);
        if (seconds == 0 && _options.RetryBackoff is { } backoff)
        {
            seconds = Positive(backoff.DelaySeconds(Math.Max(1, counted)));
        }

        if (seconds == 0 && _engine.Layout == RedisLayout.Legacy && _options.RetryAfter is { } lease)
        {
            seconds = Positive(lease.TotalSeconds);
        }

        return seconds > 0 ? TimeSpan.FromSeconds(Math.Min(seconds, TimeSpan.MaxValue.TotalSeconds / 2)) : TimeSpan.Zero;
    }

    private static double Positive(double seconds) => double.IsFinite(seconds) && seconds > 0 ? seconds : 0;

    /// <summary>
    /// The legacy element a failed delivery goes back with: the body with only <c>attempts</c> raised (every other key kept as is),
    /// re-framed with its headers. A body whose <c>attempts</c> cannot be rewritten in place is re-encoded from the decoded
    /// envelope instead, so the retry is still counted.
    /// </summary>
    private static RedisValue RetryBody(Envelope envelope, string body, IReadOnlyDictionary<string, string> headers)
    {
        string bumped;
        try
        {
            bumped = RedisReleaseBody.Build(body);
        }
        catch (BabelQueueException)
        {
            bumped = EnvelopeCodec.Encode(envelope with { Attempts = envelope.Attempts + 1 });
        }

        return RedisFrame.FrameValue(bumped, headers);
    }

    /// <summary>
    /// The DLQ record of an exhausted message (ADR-0009): the envelope with the counted attempts plus the additive
    /// <c>dead_letter</c> block (<c>reason: failed</c>). On the legacy layout the header frame is carried over; if the record
    /// cannot be built the raw element is dead-lettered instead — the message is never lost.
    /// </summary>
    private RedisValue FailedRecord(
        Envelope envelope,
        IReadOnlyDictionary<string, string> headers,
        Exception error,
        RedisReservation reservation,
        int counted)
    {
        try
        {
            var dead = DeadLetters.Annotate(
                envelope with { Attempts = counted },
                "failed",
                _queue,
                attempts: counted,
                error: error.Message,
                exception: error.GetType().FullName);
            var encoded = EnvelopeCodec.Encode(dead);
            return _engine.Layout == RedisLayout.Legacy ? RedisFrame.FrameValue(encoded, headers) : encoded;
        }
#pragma warning disable CA1031 // A record that cannot be built must not strand the message.
        catch (Exception)
#pragma warning restore CA1031
        {
            return reservation.HandlerBody;
        }
    }

    /// <summary>
    /// The terminal drop (ADR-0044): acks the reservation, writes nothing to the dead-letter list and emits exactly one warning
    /// record (<c>reason</c>, <c>meta_id</c>, <c>trace_id</c>, <c>queue</c>, <c>attempts</c>). A reservation that had already
    /// expired is not ours to finish: only the "reservation expired" warning is raised then.
    /// </summary>
    private async Task DropAsync(RedisReservation reservation, string reason, Envelope envelope, int attempts)
    {
        if (!await _engine.AckAsync(reservation).ConfigureAwait(false))
        {
            _options.OnWarning?.Invoke(RedisQueue.ExpiredWarning);
            return;
        }

        var record = string.Create(
            CultureInfo.InvariantCulture,
            $"BabelQueue: terminal drop, the dead-letter queue is off: reason={reason} meta_id={envelope.Meta?.Id} trace_id={envelope.TraceId} queue={_queue} attempts={attempts}");
        if (_options.OnWarning is { } warn)
        {
            warn(record);
        }
        else
        {
            Console.Error.WriteLine(record);
        }
    }

    private static string RejectedBodyMessage(string cause) => "Rejected a BabelQueue body from Redis: " + (cause.EndsWith('.') ? cause : cause + ".");

    /// <summary>
    /// A body the consumer rejects before any handler (ADR-0045): <see cref="RedisConsumerOptions.OnError"/> is told, then the body is
    /// dead-lettered unchanged in the ADR-0035 record, like every poison element (also with the dead-letter list off, ADR-0037 decision 5).
    /// </summary>
    private async Task DeadLetterRejectedBodyAsync(RedisReservation reservation, string body, Exception cause, Envelope? envelope = null)
    {
        _options.OnError?.Invoke(cause, envelope ?? new Envelope(null, null, null, null, 0, null), body);
        await DeadLetterAsync(
            reservation,
            PoisonRecordFor(reservation, Encoding.UTF8.GetBytes(body)),
            "poison element moved to the dead-letter list",
            "poison",
            string.Empty).ConfigureAwait(false);
    }

    private Task DeadLetterPoisonAsync(RedisReservation reservation)
        => DeadLetterAsync(
            reservation,
            PoisonRecordFor(reservation, PoisonBodyBytes(reservation)),
            "poison element moved to the dead-letter list",
            "poison",
            string.Empty);

    /// <summary>
    /// The bytes of a poison element as the DLQ record carries them: the stored element, with a legacy header frame
    /// (ADR-0028) unwrapped so the record is the ADR-0035 record of the envelope body itself. An element that is not
    /// valid UTF-8 is kept byte for byte (it cannot be a frame).
    /// </summary>
    private byte[] PoisonBodyBytes(RedisReservation reservation)
    {
        var stored = (byte[]?)reservation.HandlerBody ?? [];
        if (_engine.Layout != RedisLayout.Legacy)
        {
            return stored;
        }

        try
        {
            var (body, _) = RedisFrame.Unframe(StrictUtf8.GetString(stored));
            return Encoding.UTF8.GetBytes(body);
        }
        catch (DecoderFallbackException)
        {
            return stored;
        }
    }

    /// <summary>
    /// The poison DLQ record (ADR-0035, broker-bindings §1.1 / §1.3): <paramref name="body"/> spliced byte for byte
    /// with an additive <c>dead_letter</c> block (<c>reason: poison</c>, <c>original_queue</c>, <c>attempts: 0</c>,
    /// <c>lang: dotnet</c>), or the <c>raw</c> wrapper when the body is not a spliceable JSON object. If the record
    /// cannot be built the stored element is dead-lettered instead — the message is never lost.
    /// </summary>
    private RedisValue PoisonRecordFor(RedisReservation reservation, byte[] body)
    {
        try
        {
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream, PoisonWriterOptions))
            {
                writer.WriteStartObject();
                writer.WriteString("reason", "poison");
                writer.WriteString("error", "Redis value is not a conformant BabelQueue envelope.");
                writer.WriteString("exception", typeof(BabelQueueException).FullName);
                writer.WriteNumber("failed_at", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                writer.WriteString("original_queue", _queue);
                writer.WriteNumber("attempts", 0);
                writer.WriteString("lang", EnvelopeCodec.SourceLang);
                writer.WriteEndObject();
            }

            return PoisonRecord.Build(body, Encoding.UTF8.GetString(stream.ToArray()));
        }
#pragma warning disable CA1031 // Never lose the message: fall back to the stored element.
        catch (Exception)
#pragma warning restore CA1031
        {
            return reservation.HandlerBody;
        }
    }

    /// <summary>
    /// Moves the reservation to the dead-letter list. Only when the move happened (the reservation had not expired) the
    /// optional <see cref="RedisConsumerOptions.DeadLetterObserver"/> is told, once, with <paramref name="reason"/> and the
    /// source queue (<paramref name="sourceQueue"/>, else the consumer's queue); an expired reservation writes nothing and
    /// is not reported (ADR-0039 section 5.1).
    /// </summary>
    private async Task DeadLetterAsync(
        RedisReservation reservation, RedisValue body, string movedWarning, string reason, string sourceQueue)
    {
        var moved = await _engine.DeadLetterAsync(reservation, body).ConfigureAwait(false);
        _options.OnWarning?.Invoke(moved ? movedWarning : RedisQueue.ExpiredWarning);
        if (moved && _options.DeadLetterObserver is { } observer)
        {
            observer.NotifySafely(new DeadLetterEvent(
                IsBlankQueue(sourceQueue) ? _queue : sourceQueue, _engine.DeadLetter, reason));
        }
    }

    /// <summary>
    /// Blank in the shared cross-SDK sense (ADR-0031): empty or only ASCII whitespace (space, <c>\t</c>, <c>\n</c>, U+000B,
    /// <c>\f</c>, <c>\r</c>) -- not <see cref="string.IsNullOrWhiteSpace"/>, which also counts Unicode spaces.
    /// </summary>
    private static bool IsBlankQueue(string? value)
    {
        if (value is null)
        {
            return true;
        }

        foreach (var c in value)
        {
            if (c != ' ' && (c < '\t' || c > '\r'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The DLQ record of an unmapped URN (ADR-0009): the original envelope plus the additive <c>dead_letter</c>
    /// block (<c>reason: unknown_urn</c>, <c>original_queue</c>, <c>attempts</c>, <c>lang: dotnet</c>). On the
    /// legacy layout the header frame is carried over so <c>traceparent</c> survives; if the envelope cannot be
    /// re-encoded the raw element is dead-lettered instead — the message is never lost.
    /// </summary>
    private RedisValue UnknownUrnRecord(
        Envelope envelope,
        IReadOnlyDictionary<string, string> headers,
        UnknownUrnException error,
        RedisReservation reservation)
    {
        try
        {
            var dead = DeadLetters.Annotate(
                envelope,
                "unknown_urn",
                _queue,
                error: error.Message,
                exception: typeof(UnknownUrnException).FullName);
            var encoded = EnvelopeCodec.Encode(dead);
            return _engine.Layout == RedisLayout.Legacy ? RedisFrame.FrameValue(encoded, headers) : encoded;
        }
#pragma warning disable CA1031 // A record that cannot be built must not strand the message.
        catch (Exception)
#pragma warning restore CA1031
        {
            return reservation.HandlerBody;
        }
    }

    private async Task AckAsync(RedisReservation reservation)
    {
        if (!await _engine.AckAsync(reservation).ConfigureAwait(false))
        {
            _options.OnWarning?.Invoke(RedisQueue.ExpiredWarning);
        }
    }
}

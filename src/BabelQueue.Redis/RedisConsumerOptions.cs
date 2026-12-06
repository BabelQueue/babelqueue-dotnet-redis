namespace BabelQueue.Redis;

/// <summary>Tuning and hooks for <see cref="RedisConsumer"/>.</summary>
public sealed class RedisConsumerOptions
{
    /// <summary>
    /// Which key layout to speak (broker-bindings §1.1). Default <see cref="RedisLayout.Legacy"/>
    /// (the .NET-owned reliable queue, key names unchanged); <see cref="RedisLayout.Zset"/> is the
    /// Laravel-compatible sorted-set layout for a queue shared with PHP.
    /// </summary>
    public RedisLayout Layout { get; set; } = RedisLayout.Legacy;

    /// <summary>
    /// Key prefix of the <see cref="RedisLayout.Zset"/> layout: the ready list is
    /// <c>&lt;KeyPrefix&gt;&lt;queue&gt;</c>. Default <c>queues:</c> (Laravel). Ignored by
    /// <see cref="RedisLayout.Legacy"/>. On Redis Cluster the queue name must carry a hash tag
    /// (<c>{orders}</c>) so every key lands in one slot; the SDK uses the name as given.
    /// </summary>
    public string KeyPrefix { get; set; } = "queues:";

    /// <summary>
    /// Suffix appended to the queue key to name the per-queue processing (reservation)
    /// list of the <see cref="RedisLayout.Legacy"/> layout. Default <c>:processing</c>.
    /// </summary>
    public string ProcessingSuffix { get; set; } = ":processing";

    /// <summary>
    /// How long a reservation may stay unacknowledged before it is recovered (Laravel
    /// <c>retry_after</c>). Default 90 seconds. <c>null</c> disables recovery (zset: <c>:reserved</c> is
    /// never migrated; legacy: deadlines are written as <c>+inf</c>). A negative value is a configuration
    /// error (<see cref="ArgumentOutOfRangeException"/> when the consumer is created).
    /// </summary>
    public TimeSpan? RetryAfter { get; set; } = TimeSpan.FromSeconds(90);

    /// <summary>
    /// Max members moved per migrate / sweep pass. Default -1 (no limit); a positive value bounds
    /// the work done before each reserve.
    /// </summary>
    public int MigrationBatchSize { get; set; } = -1;

    /// <summary>Overrides the clock (tests / conformance). Default: the system clock.</summary>
    public Func<DateTimeOffset>? Clock { get; set; }

    /// <summary>
    /// The dead-letter list poison messages are written to. Default <c>&lt;ready key&gt;.dlq</c>
    /// (<c>queues:&lt;name&gt;.dlq</c> for zset, <c>&lt;name&gt;.dlq</c> for legacy).
    /// </summary>
    public string? DeadLetterKey { get; set; }

    /// <summary>
    /// Whether the consumer dead-letters an exhausted message and an unmapped URN to <see cref="DeadLetterKey"/> (ADR-0044
    /// decision 6). Default <c>true</c>: unchanged behaviour. With <c>false</c> an exhausted message
    /// (<see cref="MaxTries"/> reached) and an unmapped URN with no <see cref="OnUnknownUrn"/> hook are a <b>terminal drop</b>:
    /// the reservation is acked, nothing is written to the dead-letter list and exactly one warning
    /// (<c>reason=exhausted</c> / <c>reason=dead_letter_disabled</c>, with <c>meta_id</c>, <c>trace_id</c>, <c>queue</c> and
    /// <c>attempts</c>) goes to <see cref="OnWarning"/> (standard error when that is not set). A poison element is
    /// <b>still</b> dead-lettered: it is written in every configuration (ADR-0037 decision 5).
    /// </summary>
    public bool DeadLetterEnabled { get; set; } = true;

    /// <summary>
    /// Deliveries a failing handler gets before the message is dead-lettered (<see cref="DeadLetterEnabled"/>) or, with the
    /// dead-letter list off, dropped with a warning (ADR-0044 decision 3). Default 3 (the total number of deliveries, the first
    /// included). The count is the stored <c>attempts</c> + 1: the zset layout's reserve script already counts it; on the
    /// legacy layout a failed delivery is re-armed with <c>attempts + 1</c> and a delay
    /// (<see cref="ReleaseDelay"/>), so it is retried later, not at once. A value below 1 is a configuration error
    /// (<see cref="ArgumentOutOfRangeException"/> when the consumer is created).
    /// </summary>
    public int MaxTries { get; set; } = 3;

    /// <summary>What to do with a message whose handler threw, below <see cref="MaxTries"/>. Default <see cref="RedisFailureAction.Leave"/>.</summary>
    public RedisFailureAction OnHandlerFailure { get; set; } = RedisFailureAction.Leave;

    /// <summary>
    /// Delay before a failed message (below <see cref="MaxTries"/>) is delivered again. Default zero (= use
    /// <see cref="RetryBackoff"/>, else <see cref="RetryAfter"/>). Zset layout: applied by <see cref="RedisFailureAction.Release"/>
    /// (the body is parked on <c>:delayed</c>); <see cref="RedisFailureAction.Leave"/> waits for <see cref="RetryAfter"/> as before.
    /// Legacy layout (no delayed set): the reservation is <b>re-armed</b> for <c>floor(now) + delay</c> with <c>attempts + 1</c>,
    /// for both actions; the delay is this value when it is positive, else <see cref="RetryBackoff"/>, else <see cref="RetryAfter"/>
    /// measured from the failure (not from the reserve). With none of them (<c>RetryAfter = null</c>, no backoff) the
    /// <c>attempts + 1</c> body goes straight back to the ready list.
    /// </summary>
    public TimeSpan ReleaseDelay { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Optional retry backoff (ADR-0034 section 9): <c>d(n)</c> for the counted attempt <c>n</c>, used when
    /// <see cref="ReleaseDelay"/> is not positive. <c>null</c> (the default) means none; a policy whose delay for the counted attempt is
    /// 0 is skipped like an unset one (the legacy layout then falls through to <see cref="RetryAfter"/>). Applies to the zset <see cref="RedisFailureAction.Release"/> and to the legacy re-arm.
    /// </summary>
    public RetryBackoffPolicy? RetryBackoff { get; set; }

    /// <summary>Max messages reserved and routed per <see cref="RedisConsumer.PollAsync"/> call (default 10).</summary>
    public int MaxMessages { get; set; } = 10;

    /// <summary>
    /// Upper bound of the sleep between empty polls in <see cref="RedisConsumer.RunAsync"/>: the wait starts
    /// at 100 ms, doubles on every empty poll up to this cap and resets when a message arrives
    /// (StackExchange.Redis has no blocking <c>BLPOP</c> on its multiplexed connection, so both layouts
    /// sleep-poll). Default 1 second, which is also the maximum (ADR-0033 section 10: 100 ms doubling, 1 s cap):
    /// a larger value is clamped to <see cref="MaxIdleDelay"/>, a negative one to zero.
    /// <see cref="TimeSpan.Zero"/> polls continuously.
    /// </summary>
    public TimeSpan IdleDelay
    {
        get => _idleDelay;
        set => _idleDelay = value < TimeSpan.Zero ? TimeSpan.Zero : value > MaxIdleDelay ? MaxIdleDelay : value;
    }

    /// <summary>The hard upper bound of <see cref="IdleDelay"/> (1 second).</summary>
    public static readonly TimeSpan MaxIdleDelay = TimeSpan.FromSeconds(1);

    private TimeSpan _idleDelay = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Called for a non-conformant envelope, an unmapped URN (with no <see cref="OnUnknownUrn"/>), or a throwing handler. The
    /// first two are then dead-lettered (an unmapped URN is dropped with a warning instead when
    /// <see cref="DeadLetterEnabled"/> is off); a throwing handler is retried until <see cref="MaxTries"/>, then dead-lettered
    /// (<c>reason: failed</c>) or dropped with a warning. The poll loop never stops.
    /// </summary>
    public Action<Exception, Envelope, string>? OnError { get; set; }

    /// <summary>Called instead of erroring when a URN has no handler; the message is then acked (removed), not dead-lettered.</summary>
    public Func<Envelope, string, CancellationToken, Task>? OnUnknownUrn { get; set; }

    /// <summary>
    /// Called with a short message for non-fatal events: a poison element dead-lettered, or an ack /
    /// release on a reservation that already expired ("reservation expired" — not an error). It also receives the one
    /// terminal-drop warning of ADR-0044 (<see cref="DeadLetterEnabled"/> off); when it is <c>null</c> that warning goes to
    /// standard error so a drop is never silent.
    /// </summary>
    public Action<string>? OnWarning { get; set; }

    /// <summary>
    /// Optional hook called once per element this consumer <b>moved</b> to the dead-letter list, after the move is
    /// confirmed (ADR-0039 section 5.1): a poison element or a non-conformant envelope (<c>reason</c> <c>poison</c>) and an
    /// unmapped URN with no <see cref="OnUnknownUrn"/> hook (<c>unknown_urn</c>), and a message whose handler kept failing up to
    /// <see cref="MaxTries"/> (<c>failed</c>). It is not called for a terminal drop (<see cref="DeadLetterEnabled"/> off: nothing is
    /// written), nor when the reservation had
    /// already expired (nothing is written). An exception it throws is caught and logged by
    /// <see cref="DeadLetterObservers.NotifySafely"/> and never changes the settle outcome. <c>null</c> (the default)
    /// changes nothing; <see cref="Tracing.MetricsDeadLetterObserver"/> counts <c>babelqueue.dlq.messages</c>.
    /// </summary>
    public IDeadLetterObserver? DeadLetterObserver { get; set; }
}

namespace BabelQueue.Redis;

/// <summary>
/// What <see cref="RedisConsumer"/> does with a reserved message whose handler threw, while it is below
/// <see cref="RedisConsumerOptions.MaxTries"/> (the delivery that reaches the cap is dead-lettered, or dropped with a warning
/// when <see cref="RedisConsumerOptions.DeadLetterEnabled"/> is off, whatever the action).
/// </summary>
public enum RedisFailureAction
{
    /// <summary>
    /// Leave the message reserved (the default). Zset: it comes back after <see cref="RedisConsumerOptions.RetryAfter"/> through
    /// the migrate pass; the <c>:reserved</c> member already carries <c>attempts + 1</c>. Legacy: the same as
    /// <see cref="Release"/> (the layout has no delayed set): the reservation is re-armed with <c>attempts + 1</c> and a new
    /// deadline <c>floor(now) + delay</c> (<see cref="RedisConsumerOptions.ReleaseDelay"/>, else
    /// <see cref="RedisConsumerOptions.RetryBackoff"/>, else <see cref="RedisConsumerOptions.RetryAfter"/>), so the failed delivery
    /// is counted and delayed (a crashed worker's reservation, by contrast, is still recovered byte for byte with no increment).
    /// </summary>
    Leave = 0,

    /// <summary>
    /// Release it for redelivery with <c>attempts + 1</c> (unknown keys and the header frame preserved). Zset: one script drops the
    /// <c>:reserved</c> member and parks the body on <c>:delayed</c> at <c>floor(now) + ceil(delay)</c>, the delay being
    /// <see cref="RedisConsumerOptions.ReleaseDelay"/> when positive, else <see cref="RedisConsumerOptions.RetryBackoff"/>, else none.
    /// Legacy: re-armed in place exactly like <see cref="Leave"/> (new deadline <c>floor(now) + delay</c>); only when there is no
    /// delay at all (<see cref="RedisConsumerOptions.RetryAfter"/> <c>null</c>, no <see cref="RedisConsumerOptions.ReleaseDelay"/>,
    /// no backoff) does the body go straight back to the ready list.
    /// </summary>
    Release = 1,
}

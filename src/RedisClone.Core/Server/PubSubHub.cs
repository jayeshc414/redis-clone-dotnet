namespace RedisClone.Server;

/// <summary>Channel and pattern subscriptions. Completed in M4.</summary>
public sealed class PubSubHub
{
    public int ChannelCount => 0;

    public int PatternCount => 0;

    public void UnsubscribeAll(ClientSession client, bool notify)
    {
    }
}

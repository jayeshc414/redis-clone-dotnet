using RedisClone.Server;

namespace RedisClone.Tests.Support;

/// <summary>The same server, but on the sharded multi-core executor with 4 shards.</summary>
public class ShardedServerFixture : ServerFixture
{
    protected override ServerConfig CreateConfig()
    {
        var c = base.CreateConfig();
        c.Mode = ExecutionMode.Sharded;
        c.Shards = 4;
        return c;
    }
}

/// <summary>Sharded, with relaxed pipeline ordering (parallel dispatch of keyed commands).</summary>
public class RelaxedShardedServerFixture : ShardedServerFixture
{
    protected override ServerConfig CreateConfig()
    {
        var c = base.CreateConfig();
        c.PipelineOrdering = PipelineOrdering.Relaxed;
        return c;
    }
}

using Microsoft.AspNetCore.Components;
using RedisClone.Dashboard.Services;

namespace RedisClone.Dashboard.Components.Shared;

/// <summary>
/// Base for screens: re-renders after every poll and tells the page when the user picked another server.
/// </summary>
public abstract class DashboardPage : ComponentBase, IDisposable
{
    private string? _endpoint;

    [Inject] protected DashboardSession Session { get; set; } = default!;

    protected override void OnInitialized()
    {
        _endpoint = Session.Endpoint;
        Session.Changed += OnSessionChanged;
    }

    private void OnSessionChanged() => _ = InvokeAsync(async () =>
    {
        if (!string.Equals(_endpoint, Session.Endpoint, StringComparison.Ordinal))
        {
            _endpoint = Session.Endpoint;
            await OnServerChangedAsync();
        }

        await OnPolledAsync();
        StateHasChanged();
    });

    /// <summary>Called on the UI thread after the selected server changed.</summary>
    protected virtual Task OnServerChangedAsync() => Task.CompletedTask;

    /// <summary>Called on the UI thread after each poll (and other session changes).</summary>
    protected virtual Task OnPolledAsync() => Task.CompletedTask;

    /// <summary>Runs an action against the shared connection, turning failures into a message.</summary>
    protected async Task<string?> TryAsync(Func<IRedisClient, Task> action)
    {
        try
        {
            await action(await Session.GetClientAsync());
            return null;
        }
        catch (Exception ex)
        {
            return ex.Message;
        }
    }

    public virtual void Dispose()
    {
        Session.Changed -= OnSessionChanged;
        GC.SuppressFinalize(this);
    }
}

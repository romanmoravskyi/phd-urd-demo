using Demo.Web.Incidents;

namespace Demo.Web.Components;

/// <summary>
/// Per-circuit interface state: how many incidents the operator has seen (the unread count on the Anomalies
/// nav item). The count starts at the incidents already known when the circuit opens, so the badge shows
/// only incidents that appeared since the operator opened the web app or last opened Anomalies.
/// </summary>
public sealed class UiSession(IncidentPoller incidents)
{
    public int IncidentsSeen { get; set; } = incidents.Count;
}

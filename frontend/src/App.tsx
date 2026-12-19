import { useEffect, useMemo, useRef, useState } from 'react';
import {
  AlertTriangle,
  ArrowRightLeft,
  CheckCircle2,
  PackageCheck,
  PackagePlus,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
  Snowflake,
  Truck,
  Warehouse,
  Zap,
} from 'lucide-react';
import {
  ApiAuthError,
  ApiConflictError,
  ApiContentionError,
  DEFAULT_ADMIN_KEY,
  api,
  newRequestId,
} from './api';
import type { AppState, Bundle, BundleAlternative, Claim, Shelter, Urgency } from './types';

const VOLUNTEERS = ['Maya (Van-01)', 'Kabir (Bike-04)', 'Asha (SUV-02)'];
const POLL_INTERVAL_MS = 3000;

interface RaceOutcome {
  volunteer: string;
  status: 'ok' | 'conflict';
  message: string;
  alternatives: BundleAlternative[];
}

function getPendingReroute(claim: Claim) {
  return claim.pendingReroute ?? claim.reroutePrompt ?? null;
}

export default function App() {
  const [state, setState] = useState<AppState | null>(null);
  const [pollOnline, setPollOnline] = useState(false);
  const [lastSyncedAt, setLastSyncedAt] = useState<string>('');
  const [activeVolunteer, setActiveVolunteer] = useState(VOLUNTEERS[0]);
  const [targetShelters, setTargetShelters] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [adminKey, setAdminKey] = useState<string>(DEFAULT_ADMIN_KEY);
  const [toast, setToast] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);

  // Pile -> Bundle Intake state
  const [showIntake, setShowIntake] = useState(false);
  const [intakePoint, setIntakePoint] = useState('CP-NORTH');
  const [intakeNotes, setIntakeNotes] = useState('2 bags: 12 wool blankets, 8 winter jackets, 3 torn');

  // Race Condition Demo state
  const [raceBundleId, setRaceBundleId] = useState<string>('B-101');
  const [raceOutcomes, setRaceOutcomes] = useState<RaceOutcome[] | null>(null);

  // Inline shelter editor state
  const [editingShelter, setEditingShelter] = useState<string | null>(null);
  const [editBlankets, setEditBlankets] = useState(0);
  const [editJackets, setEditJackets] = useState(0);
  const [editUrgency, setEditUrgency] = useState<Urgency>('HIGH');

  const pollInFlight = useRef(false);

  // Primary real-time sync: refetch stock, needs, claims, and ledger every 3 seconds
  useEffect(() => {
    let active = true;

    const fetchState = async (showError = false) => {
      if (pollInFlight.current) return;
      pollInFlight.current = true;
      try {
        const next = await api.getState();
        if (!active) return;
        setState(next);
        setPollOnline(true);
        setLastSyncedAt(new Date().toLocaleTimeString());
      } catch (e) {
        if (!active) return;
        setPollOnline(false);
        if (showError && e instanceof Error) {
          setToast({ kind: 'err', text: e.message });
        }
      } finally {
        pollInFlight.current = false;
      }
    };

    fetchState(true);
    const timer = window.setInterval(() => {
      fetchState(false);
    }, POLL_INTERVAL_MS);

    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, []);

  const nowEpoch = state?.serverTimeEpoch ?? Math.floor(Date.now() / 1000);

  const isBundleReclaimable = (b: Bundle) =>
    b.status === 'AVAILABLE' ||
    (b.status === 'CLAIMED' && b.leaseExpiresAt != null && b.leaseExpiresAt < nowEpoch);

  const totals = useMemo(() => {
    if (!state) {
      return { availB: 0, availJ: 0, resB: 0, resJ: 0, transitB: 0, transitJ: 0, delB: 0, delJ: 0 };
    }
    const availB = state.collectionPoints.reduce((s, p) => s + p.availableBlankets, 0);
    const availJ = state.collectionPoints.reduce((s, p) => s + p.availableJackets, 0);
    const resB = state.collectionPoints.reduce((s, p) => s + p.reservedBlankets, 0);
    const resJ = state.collectionPoints.reduce((s, p) => s + p.reservedJackets, 0);
    const transitB = state.collectionPoints.reduce((s, p) => s + (p.inTransitBlankets || 0), 0);
    const transitJ = state.collectionPoints.reduce((s, p) => s + (p.inTransitJackets || 0), 0);
    const delB = state.collectionPoints.reduce((s, p) => s + (p.deliveredBlankets || 0), 0);
    const delJ = state.collectionPoints.reduce((s, p) => s + (p.deliveredJackets || 0), 0);
    return { availB, availJ, resB, resJ, transitB, transitJ, delB, delJ };
  }, [state]);

  const claimableBundles = useMemo(
    () => (state?.bundles || []).filter((b) => isBundleReclaimable(b)),
    [state, nowEpoch]
  );

  const shelterMap = useMemo(() => {
    const map: Record<string, Shelter> = {};
    for (const s of state?.shelters || []) map[s.shelterId] = s;
    return map;
  }, [state]);

  const activeVolunteerPendingReroutes = useMemo(() => {
    return (state?.claims || []).filter(
      (c) =>
        c.volunteerId === activeVolunteer &&
        (c.status === 'CLAIMED' || c.status === 'IN_TRANSIT') &&
        getPendingReroute(c) !== null
    );
  }, [state, activeVolunteer]);

  const resolveAdminKey = (): string | null => {
    if (adminKey.trim()) return adminKey.trim();
    const entered = window.prompt('Enter Admin Key (X-Admin-Key) for this admin action:');
    if (!entered || !entered.trim()) return null;
    const trimmed = entered.trim();
    setAdminKey(trimmed);
    return trimmed;
  };

  const runAction = async (fn: () => Promise<{ state: AppState }>, okMsg?: string) => {
    setBusy(true);
    try {
      const res = await fn();
      setState(res.state);
      setPollOnline(true);
      setLastSyncedAt(new Date().toLocaleTimeString());
      if (okMsg) setToast({ kind: 'ok', text: okMsg });
    } catch (err) {
      if (err instanceof ApiContentionError) {
        setToast({
          kind: 'err',
          text: `Busy, tap again (retry in ~${err.retryAfter}s) — this hub is handling concurrent updates.`,
        });
      } else if (err instanceof ApiConflictError) {
        if (err.state) setState(err.state);
        setToast({ kind: 'err', text: err.message });
      } else if (err instanceof ApiAuthError) {
        setAdminKey('');
        setToast({ kind: 'err', text: err.message });
      } else if (err instanceof Error) {
        setToast({ kind: 'err', text: err.message });
      }
    } finally {
      setBusy(false);
    }
  };

  const handleClaim = async (bundle: Bundle, volunteerOverride?: string) => {
    const shelterId = targetShelters[bundle.bundleId] || state?.shelters[0]?.shelterId || 'SH-HOPE';
    const volunteer = volunteerOverride || activeVolunteer;
    const reqId = newRequestId();
    await runAction(
      () => api.claimBundle(bundle.bundleId, volunteer, shelterId, reqId),
      `${volunteer} claimed ${bundle.bundleId} → ${shelterMap[shelterId]?.name || shelterId}`
    );
  };

  const simulateSimultaneousRace = async () => {
    if (!state) return;
    const bundle =
      state.bundles.find((b) => b.bundleId === raceBundleId && isBundleReclaimable(b)) ||
      claimableBundles[0];
    if (!bundle) {
      setToast({ kind: 'err', text: 'No claimable bundle left to race. Reset demo or sort a new pile.' });
      return;
    }
    const shelterId = targetShelters[bundle.bundleId] || state.shelters[0]?.shelterId || 'SH-HOPE';
    const v1 = VOLUNTEERS[0];
    const v2 = VOLUNTEERS[1];

    setBusy(true);
    const settled = await Promise.allSettled([
      api.claimBundle(bundle.bundleId, v1, shelterId, newRequestId()),
      api.claimBundle(bundle.bundleId, v2, shelterId, newRequestId()),
    ]);

    const outcomes: RaceOutcome[] = settled.map((res, idx) => {
      const vol = idx === 0 ? v1 : v2;
      if (res.status === 'fulfilled') {
        setState(res.value.state);
        return {
          volunteer: vol,
          status: 'ok',
          message: `200 OK — Locked ${bundle.bundleId} (claim ${res.value.claim.claimId})`,
          alternatives: [],
        };
      }
      const err = res.reason;
      if (err instanceof ApiContentionError) {
        return {
          volunteer: vol,
          status: 'conflict',
          message: `503 Busy — Busy, tap again (retry in ~${err.retryAfter}s)`,
          alternatives: [],
        };
      }
      if (err instanceof ApiConflictError) {
        if (err.state) setState(err.state);
        return {
          volunteer: vol,
          status: 'conflict',
          message: `409 Conflict — ${err.message}`,
          alternatives: err.alternatives,
        };
      }
      return {
        volunteer: vol,
        status: 'conflict',
        message: err?.message || 'Claim failed',
        alternatives: [],
      };
    });

    setRaceOutcomes(outcomes);
    setBusy(false);
  };

  const openShelterEditor = (s: Shelter) => {
    setEditingShelter(s.shelterId);
    setEditBlankets(s.blanketsNeeded);
    setEditJackets(s.jacketsNeeded);
    setEditUrgency(s.urgency);
  };

  const saveShelterEdit = async (shelterId: string) => {
    await runAction(
      () => api.updateShelterNeed(shelterId, editBlankets, editJackets, editUrgency),
      `Updated ${shelterMap[shelterId]?.name || shelterId} — checked active routes for reroutes.`
    );
    setEditingShelter(null);
  };

  if (!state) {
    return (
      <div className="app-shell">
        <div className="panel">Loading Blanket Run live dispatch state...</div>
      </div>
    );
  }

  return (
    <div className="app-shell">
      {/* Header */}
      <header className="topbar">
        <div className="brand">
          <div className="brand-icon">
            <Snowflake size={22} color="#fff" />
          </div>
          <div>
            <h1>Blanket Run</h1>
            <p>AWS SAM · DynamoDB TransactWriteItems + Streams · Lazy Lease Expiry · 3s Polling</p>
          </div>
        </div>

        <div className="topbar-controls">
          <span className="ws-pill">
            <span className={`dot ${pollOnline ? 'live' : 'off'}`} />
            {pollOnline ? `Auto-Sync (3s)${lastSyncedAt ? ` · ${lastSyncedAt}` : ''}` : 'Reconnecting...'}
          </span>

          <label style={{ fontSize: '0.8rem', color: 'var(--muted)' }}>
            Acting as:{' '}
            <select value={activeVolunteer} onChange={(e) => setActiveVolunteer(e.target.value)}>
              {VOLUNTEERS.map((v) => (
                <option key={v} value={v}>
                  {v}
                </option>
              ))}
            </select>
          </label>

          <button
            className="btn"
            disabled={busy}
            onClick={() => {
              const key = resolveAdminKey();
              if (!key) return;
              setRaceOutcomes(null);
              runAction(() => api.resetDemo(key), 'Reset demo state to fresh winter dispatch.');
            }}
          >
            <RefreshCw size={14} /> Reset Demo
          </button>
        </div>
      </header>

      {/* Active volunteer pending reroute banner surfaced via polling */}
      {activeVolunteerPendingReroutes.length > 0 && (
        <div className="reroute-alert" style={{ marginTop: 12 }}>
          <div style={{ fontWeight: 700, fontSize: '0.88rem', color: '#fcd34d' }}>
            Pending Reroute / Surplus Action for {activeVolunteer} ({activeVolunteerPendingReroutes.length})
          </div>
          {activeVolunteerPendingReroutes.map((c) => {
            const prompt = getPendingReroute(c)!;
            return (
              <div
                key={c.claimId}
                style={{
                  marginTop: 8,
                  display: 'flex',
                  flexWrap: 'wrap',
                  justifyContent: 'space-between',
                  alignItems: 'center',
                  gap: 10,
                }}
              >
                <div style={{ fontSize: '0.82rem' }}>
                  <strong>{c.bundleId}</strong> (v{c.version}): {prompt.reason}
                </div>
                <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                  {prompt.suggestedShelter && (
                    <button
                      className="btn btn-amber"
                      disabled={busy}
                      onClick={() =>
                        runAction(
                          () =>
                            api.rerouteClaim(
                              c.claimId,
                              prompt.suggestedShelter!.shelterId,
                              c.volunteerId,
                              c.version,
                              newRequestId()
                            ),
                          `Rerouted ${c.claimId} to ${prompt.suggestedShelter!.name}`
                        )
                      }
                    >
                      <ArrowRightLeft size={13} /> Accept Reroute → {prompt.suggestedShelter.name}
                    </button>
                  )}
                  <button
                    className="btn btn-rose"
                    disabled={busy}
                    onClick={() =>
                      runAction(
                        () => api.returnClaim(c.claimId, c.volunteerId, c.version, newRequestId()),
                        `Returned ${c.bundleId} back to collection hub.`
                      )
                    }
                  >
                    <RotateCcw size={13} /> Return to Hub
                  </button>
                </div>
              </div>
            );
          })}
        </div>
      )}

      {/* Toast */}
      {toast && (
        <div
          className={`race-box ${toast.kind === 'ok' ? 'ok' : 'conflict'}`}
          style={{ marginTop: 12, display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}
        >
          <span>{toast.text}</span>
          <button className="btn" onClick={() => setToast(null)}>
            Dismiss
          </button>
        </div>
      )}

      {/* Conservation of Stock KPIs (4 buckets + invariant total) */}
      <section className="kpi-strip">
        <div className="kpi-card">
          <div className="kpi-label">Available at Hubs</div>
          <div className="kpi-value" style={{ color: '#34d399' }}>
            {totals.availB}B · {totals.availJ}J
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Reserved (Pending Pickup)</div>
          <div className="kpi-value" style={{ color: '#38bdf8' }}>
            {totals.resB}B · {totals.resJ}J
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">In-Transit</div>
          <div className="kpi-value" style={{ color: '#fbbf24' }}>
            {totals.transitB}B · {totals.transitJ}J
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Delivered to Shelters</div>
          <div className="kpi-value" style={{ color: '#a5b4fc' }}>
            {totals.delB}B · {totals.delJ}J
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Total Stock Tracked</div>
          <div className="kpi-value">
            {totals.availB + totals.resB + totals.transitB + totals.delB}B ·{' '}
            {totals.availJ + totals.resJ + totals.transitJ + totals.delJ}J
          </div>
        </div>
      </section>

      {/* Concurrency Race Simulator */}
      <section className="race-banner">
        <div>
          <div style={{ fontWeight: 700, display: 'flex', alignItems: 'center', gap: 8 }}>
            <Zap size={16} color="#38bdf8" />
            Concurrency Proof: Simultaneous Double-Claim Simulator
          </div>
          <div style={{ fontSize: '0.82rem', color: 'var(--muted)', marginTop: 2 }}>
            Fires 2 parallel <code>POST /claim</code> requests with distinct <code>requestId</code>s. DynamoDB{' '}
            <code>TransactWriteItems</code> guards on <code>status = AVAILABLE OR leaseExpiresAt &lt; :now</code>{' '}
            so exactly 1 wins.
          </div>
        </div>

        <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
          <select value={raceBundleId} onChange={(e) => setRaceBundleId(e.target.value)}>
            {claimableBundles.map((b) => (
              <option key={b.bundleId} value={b.bundleId}>
                {b.bundleId} ({b.blankets}B/{b.jackets}J · {b.status === 'CLAIMED' ? 'expired' : 'avail'})
              </option>
            ))}
          </select>
          <button
            className="btn btn-primary"
            disabled={busy || claimableBundles.length === 0}
            onClick={simulateSimultaneousRace}
          >
            <Zap size={14} /> Race Maya vs Kabir
          </button>
        </div>
      </section>

      {raceOutcomes && (
        <div className="race-results">
          {raceOutcomes.map((out) => (
            <div key={out.volunteer} className={`race-box ${out.status}`}>
              <div style={{ fontWeight: 700, display: 'flex', alignItems: 'center', gap: 6 }}>
                {out.status === 'ok' ? (
                  <ShieldCheck size={16} color="#34d399" />
                ) : (
                  <ShieldAlert size={16} color="#fb7185" />
                )}
                {out.volunteer}
              </div>
              <div style={{ marginTop: 4 }}>{out.message}</div>
              {out.alternatives.length > 0 && (
                <div style={{ marginTop: 8 }}>
                  <div style={{ fontSize: '0.75rem', color: 'var(--muted)' }}>
                    Nearby fallback bundles suggested automatically:
                  </div>
                  <div className="alt-list">
                    {out.alternatives.map((alt) => (
                      <button
                        key={alt.bundleId}
                        className="btn btn-emerald"
                        disabled={busy}
                        onClick={() => {
                          const target = state.shelters[0]?.shelterId || 'SH-HOPE';
                          runAction(
                            () => api.claimBundle(alt.bundleId, out.volunteer, target, newRequestId()),
                            `${out.volunteer} claimed fallback ${alt.bundleId}`
                          );
                        }}
                      >
                        Claim {alt.bundleId} ({alt.blankets}B/{alt.jackets}J · {alt.distanceKm}km)
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>
          ))}
        </div>
      )}

      {/* Main 3-Column Operations Grid */}
      <main className="main-grid">
        {/* Column 1: Collection Points & Bundles */}
        <section className="panel">
          <div className="panel-header">
            <h2 className="panel-title">
              <Warehouse size={18} color="#38bdf8" /> Collection Points & Bundles
            </h2>
            <button className="btn" onClick={() => setShowIntake((v) => !v)}>
              <PackagePlus size={14} /> {showIntake ? 'Close Intake' : 'Sort Pile'}
            </button>
          </div>

          {showIntake && (
            <div className="card" style={{ marginBottom: 12, borderColor: 'rgba(56,189,248,0.5)' }}>
              <div className="card-title">Sort Messy Donation Pile → Bundle</div>
              <div className="stack" style={{ marginTop: 8 }}>
                <select value={intakePoint} onChange={(e) => setIntakePoint(e.target.value)}>
                  {state.collectionPoints.map((cp) => (
                    <option key={cp.pointId} value={cp.pointId}>
                      {cp.name} ({cp.neighborhood})
                    </option>
                  ))}
                </select>
                <textarea
                  rows={2}
                  value={intakeNotes}
                  onChange={(e) => setIntakeNotes(e.target.value)}
                  placeholder="e.g. 2 bags: 10 wool blankets, 6 winter jackets, 2 torn"
                />
                <button
                  className="btn btn-primary"
                  disabled={busy}
                  onClick={() =>
                    runAction(
                      () => api.intakePile(intakePoint, intakeNotes),
                      `Sorted donation pile into a claimable bundle at ${intakePoint}.`
                    )
                  }
                >
                  Create Structured Bundle
                </button>
              </div>
            </div>
          )}

          {/* Hub summary */}
          <div className="stack" style={{ marginBottom: 14 }}>
            {state.collectionPoints.map((cp) => (
              <div key={cp.pointId} className="card">
                <div className="card-row">
                  <div>
                    <div className="card-title">{cp.name}</div>
                    <div className="card-sub">{cp.neighborhood}</div>
                  </div>
                  <div style={{ textAlign: 'right', fontSize: '0.78rem' }}>
                    <div style={{ color: '#34d399', fontWeight: 600 }}>
                      Avail: {cp.availableBlankets}B / {cp.availableJackets}J
                    </div>
                    <div style={{ color: '#38bdf8' }}>
                      Reserved: {cp.reservedBlankets}B / {cp.reservedJackets}J
                    </div>
                    <div style={{ color: '#fbbf24' }}>
                      In-Transit: {cp.inTransitBlankets || 0}B / {cp.inTransitJackets || 0}J · Del:{' '}
                      {cp.deliveredBlankets || 0}B / {cp.deliveredJackets || 0}J
                    </div>
                  </div>
                </div>
              </div>
            ))}
          </div>

          {/* Bundles list */}
          <div className="stack">
            {state.bundles.map((b) => {
              const expiredLease =
                b.status === 'CLAIMED' && b.leaseExpiresAt != null && b.leaseExpiresAt < nowEpoch;
              const canClaim = b.status === 'AVAILABLE' || expiredLease;
              return (
                <div key={b.bundleId} className="card">
                  <div className="card-row">
                    <div>
                      <div className="card-title">
                        {b.label}{' '}
                        <span className="version-tag">
                          {b.bundleId} · v{b.version}
                        </span>
                      </div>
                      <div className="card-sub">
                        {b.blankets} Blankets · {b.jackets} Jackets · {b.notes}
                      </div>
                    </div>
                    <span className={`badge ${expiredLease ? 'EXPIRED' : b.status}`}>
                      {expiredLease ? 'LEASE EXPIRED' : b.status}
                    </span>
                  </div>

                  {canClaim ? (
                    <div
                      style={{
                        display: 'flex',
                        gap: 8,
                        marginTop: 10,
                        alignItems: 'center',
                        flexWrap: 'wrap',
                      }}
                    >
                      <select
                        value={targetShelters[b.bundleId] || state.shelters[0]?.shelterId || ''}
                        onChange={(e) =>
                          setTargetShelters((prev) => ({ ...prev, [b.bundleId]: e.target.value }))
                        }
                        style={{ flex: 1, minWidth: 160 }}
                      >
                        {state.shelters.map((s) => (
                          <option key={s.shelterId} value={s.shelterId}>
                            → {s.name} ({s.urgency})
                          </option>
                        ))}
                      </select>
                      <button className="btn btn-primary" disabled={busy} onClick={() => handleClaim(b)}>
                        {expiredLease ? 'Reclaim' : 'Claim'} as {activeVolunteer.split(' ')[0]}
                      </button>
                    </div>
                  ) : (
                    <div className="card-sub" style={{ marginTop: 8 }}>
                      Claimed by <strong>{b.claimedBy}</strong>
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </section>

        {/* Column 2: Shelter Needs & Mid-Route Changes */}
        <section className="panel">
          <div className="panel-header">
            <h2 className="panel-title">
              <AlertTriangle size={18} color="#fbbf24" /> Shelter Needs Board
            </h2>
            <span style={{ fontSize: '0.75rem', color: 'var(--muted)' }}>
              Edit needs to test mid-route reroutes
            </span>
          </div>

          <div className="stack">
            {state.shelters.map((s) => {
              const totalReq = Math.max(1, s.blanketsNeeded + s.jacketsNeeded);
              const delPct = Math.min(100, ((s.blanketsDelivered + s.jacketsDelivered) / totalReq) * 100);
              const comPct = Math.min(
                100 - delPct,
                ((s.blanketsCommitted + s.jacketsCommitted) / totalReq) * 100
              );
              const overCommitted =
                s.blanketsCommitted + s.blanketsDelivered > s.blanketsNeeded ||
                s.jacketsCommitted + s.jacketsDelivered > s.jacketsNeeded;

              return (
                <div key={s.shelterId} className="card">
                  <div className="card-row">
                    <div>
                      <div className="card-title">{s.name}</div>
                      <div className="card-sub">
                        {s.neighborhood} · <span className="version-tag">v{s.version}</span>
                      </div>
                    </div>
                    <span className={`badge ${s.urgency}`}>{s.urgency}</span>
                  </div>

                  <div
                    style={{
                      display: 'grid',
                      gridTemplateColumns: '1fr 1fr',
                      gap: 8,
                      marginTop: 10,
                      fontSize: '0.8rem',
                    }}
                  >
                    <div>
                      Blankets: <strong>{s.blanketsDelivered}</strong> del /{' '}
                      <strong style={{ color: '#fbbf24' }}>{s.blanketsCommitted}</strong> en-route /{' '}
                      <strong>{s.blanketsNeeded}</strong> need
                    </div>
                    <div>
                      Jackets: <strong>{s.jacketsDelivered}</strong> del /{' '}
                      <strong style={{ color: '#fbbf24' }}>{s.jacketsCommitted}</strong> en-route /{' '}
                      <strong>{s.jacketsNeeded}</strong> need
                    </div>
                  </div>

                  <div className="progress-track">
                    <div className="progress-delivered" style={{ width: `${delPct}%` }} />
                    <div className="progress-committed" style={{ width: `${comPct}%` }} />
                  </div>

                  {overCommitted && (
                    <div style={{ color: '#fb7185', fontSize: '0.76rem', marginTop: 6 }}>
                      Surplus detected! Active routes prompted to reroute.
                    </div>
                  )}

                  {editingShelter === s.shelterId ? (
                    <div
                      style={{
                        marginTop: 10,
                        paddingTop: 10,
                        borderTop: '1px solid var(--border)',
                        display: 'flex',
                        flexWrap: 'wrap',
                        gap: 8,
                        alignItems: 'center',
                      }}
                    >
                      <label style={{ fontSize: '0.75rem' }}>
                        Blankets:
                        <input
                          type="number"
                          min={0}
                          value={editBlankets}
                          onChange={(e) => setEditBlankets(Number(e.target.value))}
                          style={{ width: 64, marginLeft: 4 }}
                        />
                      </label>
                      <label style={{ fontSize: '0.75rem' }}>
                        Jackets:
                        <input
                          type="number"
                          min={0}
                          value={editJackets}
                          onChange={(e) => setEditJackets(Number(e.target.value))}
                          style={{ width: 64, marginLeft: 4 }}
                        />
                      </label>
                      <select
                        value={editUrgency}
                        onChange={(e) => setEditUrgency(e.target.value as Urgency)}
                      >
                        <option value="CRITICAL">CRITICAL</option>
                        <option value="HIGH">HIGH</option>
                        <option value="MEDIUM">MEDIUM</option>
                        <option value="LOW">LOW</option>
                      </select>
                      <button
                        className="btn btn-amber"
                        disabled={busy}
                        onClick={() => saveShelterEdit(s.shelterId)}
                      >
                        Save & Reconcile
                      </button>
                      <button className="btn" onClick={() => setEditingShelter(null)}>
                        Cancel
                      </button>
                    </div>
                  ) : (
                    <div style={{ marginTop: 10, display: 'flex', gap: 8 }}>
                      <button className="btn" onClick={() => openShelterEditor(s)}>
                        Update Need
                      </button>
                      {(s.blanketsCommitted > 0 || s.jacketsCommitted > 0) && (
                        <button
                          className="btn btn-amber"
                          disabled={busy}
                          onClick={() =>
                            runAction(
                              () => api.updateShelterNeed(s.shelterId, 0, 0, 'LOW'),
                              `${s.name} need dropped to 0 — triggered mid-route reroute check!`
                            )
                          }
                        >
                          Simulate Need Met (Drop to 0)
                        </button>
                      )}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </section>

        {/* Column 3: Volunteer Runs & Live Audit Ledger */}
        <section className="panel">
          <div className="panel-header">
            <h2 className="panel-title">
              <Truck size={18} color="#34d399" /> Volunteer Runs & Audit Log
            </h2>
            <span className="version-tag">{state.claims.length} claims</span>
          </div>

          <div className="stack">
            {state.claims.length === 0 ? (
              <div className="card" style={{ color: 'var(--muted)', fontSize: '0.84rem' }}>
                No claimed pickups yet. Claim a bundle or click <strong>Race Maya vs Kabir</strong> above.
              </div>
            ) : (
              state.claims.map((c) => {
                const target = shelterMap[c.targetShelterId];
                const prompt = getPendingReroute(c);
                const isActive = c.status === 'CLAIMED' || c.status === 'IN_TRANSIT';
                return (
                  <div key={c.claimId} className="card">
                    <div className="card-row">
                      <div>
                        <div className="card-title">
                          {c.bundleId} → {target?.name || c.targetShelterId}
                        </div>
                        <div className="card-sub">
                          {c.volunteerId} · {c.blankets}B / {c.jackets}J ·{' '}
                          <span className="version-tag">
                            {c.claimId} · v{c.version}
                          </span>
                        </div>
                      </div>
                      <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                        {c.hasSurplus && isActive && (
                          <span className="badge SURPLUS">
                            SURPLUS +{c.surplusBlankets || 0}B/+{c.surplusJackets || 0}J
                          </span>
                        )}
                        <span className={`badge ${c.status}`}>{c.status}</span>
                      </div>
                    </div>

                    {prompt && isActive && (
                      <div className="reroute-alert">
                        <div style={{ fontWeight: 700, fontSize: '0.82rem', color: '#fcd34d' }}>
                          {prompt.type === 'CLAIM_SURPLUS'
                            ? 'Whole-Bundle Surplus Detected'
                            : prompt.type === 'URGENT_SHELTER_SPIKE'
                              ? 'Urgent Shelter Reroute Request'
                              : 'Mid-Route Reroute Alert'}
                        </div>
                        <div style={{ fontSize: '0.78rem', marginTop: 3 }}>{prompt.reason}</div>
                        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6, marginTop: 8 }}>
                          {prompt.suggestedShelter && (
                            <button
                              className="btn btn-amber"
                              disabled={busy}
                              onClick={() =>
                                runAction(
                                  () =>
                                    api.rerouteClaim(
                                      c.claimId,
                                      prompt.suggestedShelter!.shelterId,
                                      c.volunteerId,
                                      c.version,
                                      newRequestId()
                                    ),
                                  `Rerouted ${c.claimId} to ${prompt.suggestedShelter!.name}`
                                )
                              }
                            >
                              <ArrowRightLeft size={13} /> Accept Reroute →{' '}
                              {prompt.suggestedShelter.name} ({prompt.suggestedShelter.distanceKm}km)
                            </button>
                          )}
                          <button
                            className="btn btn-rose"
                            disabled={busy}
                            onClick={() =>
                              runAction(
                                () => api.returnClaim(c.claimId, c.volunteerId, c.version, newRequestId()),
                                `Returned ${c.bundleId} surplus back to hub.`
                              )
                            }
                          >
                            <RotateCcw size={13} /> Return to Hub
                          </button>
                        </div>
                      </div>
                    )}

                    {isActive && (
                      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, marginTop: 10 }}>
                        {c.status === 'CLAIMED' && (
                          <>
                            <button
                              className="btn btn-primary"
                              disabled={busy}
                              onClick={() =>
                                runAction(
                                  () => api.pickupClaim(c.claimId, c.volunteerId, c.version, newRequestId()),
                                  `${c.volunteerId} picked up ${c.bundleId} (now IN_TRANSIT).`
                                )
                              }
                            >
                              <PackageCheck size={14} /> Confirm Pickup
                            </button>
                            <button
                              className="btn btn-rose"
                              disabled={busy}
                              onClick={() => {
                                const key = resolveAdminKey();
                                if (!key) return;
                                runAction(
                                  () => api.expireClaim(c.claimId, key),
                                  `Lease expired for ${c.claimId}; ${c.bundleId} is AVAILABLE again.`
                                );
                              }}
                            >
                              Release Lease
                            </button>
                          </>
                        )}
                        <button
                          className="btn btn-emerald"
                          disabled={busy}
                          onClick={() =>
                            runAction(
                              () => api.deliverClaim(c.claimId, c.volunteerId, c.version, newRequestId()),
                              `Delivered ${c.bundleId} to ${target?.name || c.targetShelterId}!`
                            )
                          }
                        >
                          <CheckCircle2 size={14} /> Mark Delivered
                        </button>
                      </div>
                    )}
                  </div>
                );
              })
            )}
          </div>

          {/* StockLedger Audit Log */}
          <div style={{ marginTop: 16 }}>
            <div className="panel-title" style={{ fontSize: '0.9rem' }}>
              <ShieldCheck size={16} color="#818cf8" /> Immutable StockLedger Audit Log
            </div>
            <div className="ledger-list">
              {state.ledger.map((entry) => (
                <div key={entry.entryId} className="ledger-item">
                  <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8 }}>
                    <strong style={{ color: '#38bdf8' }}>{entry.eventType}</strong>
                    <span style={{ color: 'var(--muted)' }}>{entry.actor}</span>
                  </div>
                  <div style={{ marginTop: 3 }}>{entry.summary}</div>
                </div>
              ))}
            </div>
          </div>
        </section>
      </main>
    </div>
  );
}

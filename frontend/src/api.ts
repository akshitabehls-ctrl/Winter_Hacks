import type { AppState, BundleAlternative, Urgency } from './types';

export const API_BASE = import.meta.env.VITE_API_URL || 'http://127.0.0.1:8000';
export const WS_BASE = import.meta.env.VITE_WS_URL || API_BASE.replace(/^http/, 'ws') + '/ws';

export class ApiConflictError extends Error {
  alternatives: BundleAlternative[];
  state?: AppState;

  constructor(message: string, alternatives: BundleAlternative[], state?: AppState) {
    super(message);
    this.alternatives = alternatives;
    this.state = state;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
    ...init,
  });
  const data = await res.json();
  if (res.status === 409) {
    throw new ApiConflictError(data.error || 'Conflict', data.alternatives || [], data.state);
  }
  if (!res.ok) {
    throw new Error(data.error || `Request failed (${res.status})`);
  }
  return data as T;
}

export const api = {
  getState: () => request<AppState>('/state'),
  intakePile: (pointId: string, rawNotes: string, label?: string) =>
    request<{ state: AppState }>('/bundles/intake', {
      method: 'POST',
      body: JSON.stringify({ pointId, rawNotes, label }),
    }),
  claimBundle: (bundleId: string, volunteerId: string, shelterId: string, expectedVersion: number) =>
    request<{ state: AppState }>(`/bundles/${bundleId}/claim`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId, shelterId, expectedVersion }),
    }),
  pickupClaim: (claimId: string, volunteerId: string) =>
    request<{ state: AppState }>(`/claims/${claimId}/pickup`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId }),
    }),
  deliverClaim: (claimId: string, volunteerId: string) =>
    request<{ state: AppState }>(`/claims/${claimId}/deliver`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId }),
    }),
  rerouteClaim: (claimId: string, newShelterId: string, volunteerId: string) =>
    request<{ state: AppState }>(`/claims/${claimId}/reroute`, {
      method: 'POST',
      body: JSON.stringify({ newShelterId, volunteerId }),
    }),
  returnClaim: (claimId: string, volunteerId: string) =>
    request<{ state: AppState }>(`/claims/${claimId}/return`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId }),
    }),
  expireClaim: (claimId: string) =>
    request<{ state: AppState }>(`/claims/${claimId}/expire`, { method: 'POST' }),
  updateShelterNeed: (shelterId: string, blanketsNeeded: number, jacketsNeeded: number, urgency: Urgency) =>
    request<{ state: AppState }>(`/shelters/${shelterId}/needs`, {
      method: 'PATCH',
      body: JSON.stringify({ blanketsNeeded, jacketsNeeded, urgency }),
    }),
  resetDemo: () => request<{ state: AppState }>('/demo/reset', { method: 'POST' }),
};

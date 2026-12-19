import type { AppState, BundleAlternative, Claim, Urgency } from './types';

export const API_BASE = import.meta.env.VITE_API_URL || 'http://127.0.0.1:8000';
export const DEFAULT_ADMIN_KEY = import.meta.env.VITE_ADMIN_KEY || '';

export function newRequestId(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return `req-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
}

export class ApiConflictError extends Error {
  alternatives: BundleAlternative[];
  state?: AppState;

  constructor(message: string, alternatives: BundleAlternative[], state?: AppState) {
    super(message);
    this.alternatives = alternatives;
    this.state = state;
  }
}

export class ApiAuthError extends Error {
  constructor(message: string) {
    super(message);
  }
}

export class ApiContentionError extends Error {
  retryAfter: number;

  constructor(message: string, retryAfter = 1) {
    super(message);
    this.retryAfter = retryAfter;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
  });
  const data = await res.json();
  if (res.status === 409) {
    throw new ApiConflictError(data.error || 'Conflict', data.alternatives || [], data.state);
  }
  if (res.status === 503) {
    const retryAfter = Number(res.headers.get('Retry-After') || data.retryAfter || 1);
    throw new ApiContentionError(data.error || 'System is busy. Please try again.', retryAfter);
  }
  if (res.status === 403) {
    throw new ApiAuthError(data.error || 'Forbidden: valid X-Admin-Key header required');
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
  claimBundle: (
    bundleId: string,
    volunteerId: string,
    shelterId: string,
    requestId: string = newRequestId()
  ) =>
    request<{ claim: Claim; state: AppState }>(`/bundles/${bundleId}/claim`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId, shelterId, requestId }),
    }),
  pickupClaim: (
    claimId: string,
    volunteerId: string,
    version?: number,
    requestId: string = newRequestId()
  ) =>
    request<{ claim: Claim; state: AppState }>(`/claims/${claimId}/pickup`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId, version, requestId }),
    }),
  deliverClaim: (
    claimId: string,
    volunteerId: string,
    version: number,
    requestId: string = newRequestId()
  ) =>
    request<{ claim: Claim; state: AppState }>(`/claims/${claimId}/deliver`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId, version, requestId }),
    }),
  rerouteClaim: (
    claimId: string,
    newShelterId: string,
    volunteerId: string,
    version: number,
    requestId: string = newRequestId()
  ) =>
    request<{ claim: Claim; state: AppState }>(`/claims/${claimId}/reroute`, {
      method: 'POST',
      body: JSON.stringify({ newShelterId, volunteerId, version, requestId }),
    }),
  returnClaim: (
    claimId: string,
    volunteerId: string,
    version: number,
    requestId: string = newRequestId()
  ) =>
    request<{ claim: Claim; state: AppState }>(`/claims/${claimId}/return`, {
      method: 'POST',
      body: JSON.stringify({ volunteerId, version, requestId }),
    }),
  expireClaim: (claimId: string, adminKey?: string) =>
    request<{ claim: Claim; state: AppState }>(`/claims/${claimId}/expire`, {
      method: 'POST',
      headers: adminKey ? { 'X-Admin-Key': adminKey } : undefined,
    }),
  updateShelterNeed: (shelterId: string, blanketsNeeded: number, jacketsNeeded: number, urgency: Urgency) =>
    request<{ state: AppState }>(`/shelters/${shelterId}/needs`, {
      method: 'PATCH',
      body: JSON.stringify({ blanketsNeeded, jacketsNeeded, urgency }),
    }),
  resetDemo: (adminKey?: string) =>
    request<{ state: AppState }>('/demo/reset', {
      method: 'POST',
      headers: adminKey ? { 'X-Admin-Key': adminKey } : undefined,
    }),
};

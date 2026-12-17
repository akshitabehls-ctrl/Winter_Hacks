export type BundleStatus = 'AVAILABLE' | 'CLAIMED' | 'IN_TRANSIT' | 'DELIVERED';
export type ClaimStatus = 'CLAIMED' | 'IN_TRANSIT' | 'DELIVERED' | 'EXPIRED' | 'RETURNED';
export type Urgency = 'CRITICAL' | 'HIGH' | 'MEDIUM' | 'LOW';

export interface CollectionPoint {
  pointId: string;
  name: string;
  neighborhood: string;
  lat: number;
  lng: number;
  availableBlankets: number;
  availableJackets: number;
  reservedBlankets: number;
  reservedJackets: number;
}

export interface Bundle {
  bundleId: string;
  pointId: string;
  label: string;
  blankets: number;
  jackets: number;
  status: BundleStatus;
  version: number;
  claimedBy: string | null;
  claimId: string | null;
  createdAt: string;
  notes: string;
}

export interface Shelter {
  shelterId: string;
  name: string;
  neighborhood: string;
  lat: number;
  lng: number;
  urgency: Urgency;
  blanketsNeeded: number;
  jacketsNeeded: number;
  blanketsCommitted: number;
  jacketsCommitted: number;
  blanketsDelivered: number;
  jacketsDelivered: number;
  version: number;
  updatedAt: string;
}

export interface SuggestedShelter {
  shelterId: string;
  name: string;
  neighborhood: string;
  urgency: Urgency;
  unmetBlankets: number;
  unmetJackets: number;
  distanceKm: number;
}

export interface ReroutePrompt {
  reason: string;
  excessBlankets: number;
  excessJackets: number;
  suggestedShelter: SuggestedShelter | null;
  createdAt: string;
}

export interface Claim {
  claimId: string;
  bundleId: string;
  pointId: string;
  volunteerId: string;
  targetShelterId: string;
  previousShelterId?: string;
  blankets: number;
  jackets: number;
  status: ClaimStatus;
  ttlEpoch?: number | null;
  createdAt: string;
  reroutePrompt: ReroutePrompt | null;
}

export interface LedgerEntry {
  entryId: string;
  eventType: string;
  timestamp: string;
  actor: string;
  summary: string;
}

export interface AppState {
  collectionPoints: CollectionPoint[];
  bundles: Bundle[];
  shelters: Shelter[];
  claims: Claim[];
  ledger: LedgerEntry[];
}

export interface BundleAlternative {
  bundleId: string;
  label: string;
  pointId: string;
  pointName: string;
  blankets: number;
  jackets: number;
  version: number;
  distanceKm: number;
}

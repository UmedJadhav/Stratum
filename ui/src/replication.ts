import { type Reply } from './api';
export type PeerObservation = {
  role: 'Follower' | 'Candidate' | 'Leader'; leader: 0 | 1 | 2 | null;
  term: string; commit: string; applied: string; application: string; pending_messages: string;
};
export type Replication = {
  status: 'Success'; configured: boolean; mode: 'fixed_three_member_loopback'; election_control: 'manual';
  cluster_id: string | null;
  peers: { node: 0 | 1 | 2; address: string; available: boolean; observation: PeerObservation | null; error: string | null }[];
};
export type ReplicationState = { data?: Replication; loading: boolean; state: 'idle' | 'ready' | 'unsupported' | 'error'; error?: string; observedAt?: string };
const decimal = (v: unknown): v is string => typeof v === 'string' && /^(0|[1-9][0-9]{0,19})$/.test(v) && BigInt(v) <= 18446744073709551615n;
const node = (v: unknown) => v === 0 || v === 1 || v === 2;
// Validate the additive endpoint before presenting any value as an observation.
export function replicationReply(reply: Reply): Replication {
  const invalid = () => { throw new Error('Replication reply does not match the supported three-member inspection contract.'); };
  if (reply.status !== 'Success' || typeof reply.configured !== 'boolean' || reply.mode !== 'fixed_three_member_loopback' || reply.election_control !== 'manual' || !Array.isArray(reply.peers)) return invalid();
  if (!reply.configured) {
    if (reply.cluster_id !== null || reply.peers.length !== 0) return invalid();
  } else {
    if (!decimal(reply.cluster_id) || reply.peers.length !== 3) return invalid();
    for (const [index, peer] of reply.peers.entries()) {
      if (!peer || peer.node !== index || typeof peer.address !== 'string' || peer.address.length > 256 || typeof peer.available !== 'boolean' || !(peer.error === null || typeof peer.error === 'string' && peer.error.length <= 1024)) return invalid();
      if (!peer.available) { if (peer.observation !== null) return invalid(); continue; }
      const o = peer.observation;
      if (!o || !['Follower', 'Candidate', 'Leader'].includes(o.role) || !(o.leader === null || node(o.leader)) || !['term', 'commit', 'applied', 'application', 'pending_messages'].every(key => decimal(o[key]))) return invalid();
    }
  }
  return reply as Replication;
}

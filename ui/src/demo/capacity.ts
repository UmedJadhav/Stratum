/** Aggregate capacity teaching model. Constant-size state, no records allocated for the projected universe. */
export type CapacityConfig = { records: number; rate: number; recordBytes: number; hotPercent: number; cacheMiB: number; diskGiB: number; serviceMiB: number; pattern: 'steady' | 'bursty' };
export type CapacityTopology = { leader: number | null; peers: { node: number; available: boolean; slow: boolean }[] };
export type CapacityPoint = { second: number; offered: number; admitted: number; rejected: number; debt: number; hitPercent: number; phase: string };
const MiB = 1048576, GiB = 1073741824;
export const QUEUE_BYTES = 256 * MiB;
export const capacityDefaults: CapacityConfig = { records: 1000000, rate: 10000, recordBytes: 512, hotPercent: 85, cacheMiB: 64, diskGiB: 64, serviceMiB: 32, pattern: 'steady' };
const ranges: Record<Exclude<keyof CapacityConfig,'pattern'>, [number,number]> = { records:[10000,1000000000],rate:[0,500000],recordBytes:[128,4096],hotPercent:[5,99],cacheMiB:[1,4096],diskGiB:[1,8192],serviceMiB:[0,256] };
export class CapacityModel {
  enabled = false;
  config: CapacityConfig = { ...capacityDefaults };
  backlogBytes = 0; obsoleteBytes = 0; warm = 0;
  offered = 0; reads = 0; writes = 0; rejected = 0; cacheMisses = 0; cacheHits = 0; modeledCostMs = 0; servicedBytes = 0;
  totalOffered = 0n; totalReads = 0n; totalWrites = 0n; totalRejected = 0n;
  replicaCommit = 0n; replicaApplied = [0n,0n,0n]; replicaRejected = 0; totalReplicaRejected = 0n;
  lastPhase = 'Not advanced'; revision = 0;
  history: CapacityPoint[] = [];
  configure(patch: Partial<CapacityConfig>) {
    const next = { ...this.config, ...patch };
    for (const key of Object.keys(ranges) as (keyof typeof ranges)[]) {
      const [min,max]=ranges[key]; const value=next[key];
      if(!Number.isSafeInteger(value)||value<min||value>max)throw new Error(`Invalid capacity ${key}: expected integer ${min}..${max}.`);
    }
    if(next.pattern!=='steady'&&next.pattern!=='bursty')throw new Error('Invalid capacity pattern.');
    if(next.cacheMiB!==this.config.cacheMiB||next.records!==this.config.records||next.hotPercent!==this.config.hotPercent||next.recordBytes!==this.config.recordBytes)this.warm=0;
    this.config=next;this.enabled=true;this.revision++;
  }
  get baseBytes(){return this.config.records*this.config.recordBytes;}
  get allowanceBytes(){return this.config.diskGiB*GiB;}
  get physicalBytes(){return this.baseBytes+this.obsoleteBytes;}
  get amplification(){return 4+Math.floor(this.config.hotPercent/20);}
  get blockingReason(): string|null {
    if(!this.enabled)return null;
    if(this.physicalBytes>=Math.floor(this.allowanceBytes*.95))return 'Projected storage allowance has less than 5% reserve. Increase allowance or reduce the projected dataset; compaction only reclaims obsolete versions.';
    if(this.backlogBytes>=QUEUE_BYTES*.85)return 'Projected compaction backlog exceeds the admission watermark. Lower offered traffic or increase modeled service, then advance maintenance.';
    return null;
  }
  get maxLag(){return this.replicaCommit-this.replicaApplied.reduce((min,value)=>value<min?value:min,this.replicaCommit);}
  get hitPercent(){const count=this.cacheHits+this.cacheMisses;return count?100*this.cacheHits/count:0;}
  get drainSeconds(){return this.backlogBytes===0?0:this.config.serviceMiB===0?null:Math.ceil(this.backlogBytes/(this.config.serviceMiB*MiB));}
  service() {
    this.servicedBytes=Math.min(this.backlogBytes,this.config.serviceMiB*MiB);
    // Reclaim the same proportion of retained old versions; integer math also handles changing amplification settings.
    const reclaimed=this.backlogBytes ? Number(BigInt(this.obsoleteBytes)*BigInt(this.servicedBytes)/BigInt(this.backlogBytes)) : 0;
    this.backlogBytes-=this.servicedBytes;
    this.obsoleteBytes-=reclaimed;
  }
  advance(tick:number,topology:CapacityTopology) {
    if(!this.enabled)return;
    this.service();
    const phase=tick%20;
    const multiplier=this.config.pattern==='steady'?1:phase<5?2:phase<14?1:phase<18?.2:0;
    this.lastPhase=(this.config.rate===0||multiplier===0)?'Idle drain':multiplier===2?'2× traffic burst':multiplier===.2?'Read tail':'Sustained traffic';
    this.offered=Math.floor(this.config.rate*multiplier);
    const proposedWrites=Math.floor(this.offered*.35);this.reads=this.offered-proposedWrites;
    const record=this.config.recordBytes,amp=this.amplification;
    const queueRoom=Math.floor((QUEUE_BYTES-this.backlogBytes)/(record*amp));
    const storageRoom=Math.floor(Math.max(0,Math.floor(this.allowanceBytes*.95)-this.physicalBytes)/record);
    this.writes=Math.max(0,Math.min(proposedWrites,queueRoom,storageRoom));this.rejected=proposedWrites-this.writes;
    this.backlogBytes+=this.writes*record*amp;this.obsoleteBytes+=this.writes*record;
    const share=this.config.hotPercent/100,cache=this.config.cacheMiB*MiB,hotSet=Math.max(record,this.baseBytes*.01),coldSet=Math.max(record,this.baseBytes*.99);
    if(this.reads)this.warm=Math.min(1,this.warm+.12);
    const hitRatio=this.warm*Math.min(.995,share*Math.min(1,cache/hotSet)+(1-share)*Math.min(1,cache/coldSet));
    this.cacheHits=Math.floor(this.reads*hitRatio);this.cacheMisses=this.reads-this.cacheHits;
    this.modeledCostMs=Math.round((.08*hitRatio+4*(1-hitRatio)+20*this.backlogBytes/QUEUE_BYTES+(this.config.serviceMiB?this.writes*record/(this.config.serviceMiB*MiB):0))*100)/100;
    this.totalOffered+=BigInt(this.offered);this.totalReads+=BigInt(this.reads);this.totalWrites+=BigInt(this.writes);this.totalRejected+=BigInt(this.rejected);
    // Separate projected replicated workload; it does not mirror Explorer or the capacity model's local writes.
    const proposedReplica=Math.floor(this.offered*.15);
    const quorum=topology.leader!==null&&topology.peers.filter(p=>p.available).length>=2&&topology.peers.some(p=>p.available&&p.node===topology.leader);
    this.replicaRejected=quorum?0:proposedReplica;this.totalReplicaRejected+=BigInt(this.replicaRejected);
    if(quorum)this.replicaCommit+=BigInt(proposedReplica);
    for(const peer of topology.peers)if(peer.available&&topology.leader!==null){const budget=BigInt(peer.slow?500:50000);const remaining=this.replicaCommit-this.replicaApplied[peer.node];this.replicaApplied[peer.node]+=remaining<budget?remaining:budget;}
    this.history.push({second:tick,offered:this.offered,admitted:this.writes,rejected:this.rejected,debt:this.backlogBytes,hitPercent:this.hitPercent,phase:this.lastPhase});
    if(this.history.length>120)this.history.shift();
  }
  maintain(steps=5){for(let i=0;i<steps;i++)this.service();this.revision++;}
  resetLedger(){this.history=[];this.backlogBytes=0;this.obsoleteBytes=0;this.warm=0;this.offered=this.reads=this.writes=this.rejected=this.cacheMisses=this.cacheHits=this.modeledCostMs=this.servicedBytes=0;this.totalOffered=this.totalReads=this.totalWrites=this.totalRejected=0n;this.replicaCommit=0n;this.replicaApplied=[0n,0n,0n];this.replicaRejected=0;this.totalReplicaRejected=0n;this.lastPhase='Ledger reset';this.revision++;}
  snapshot(){return {drain_seconds_without_new_writes:this.drainSeconds,history:this.history.map(point=>({...point})),enabled:this.enabled,config:{...this.config},base_bytes:this.baseBytes,obsolete_bytes:this.obsoleteBytes,physical_bytes:this.physicalBytes,allowance_bytes:this.allowanceBytes,backlog_bytes:this.backlogBytes,queue_limit_bytes:QUEUE_BYTES,amplification:this.amplification,offered:this.offered,reads:this.reads,admitted_writes:this.writes,rejected_writes:this.rejected,cache_hits:this.cacheHits,cache_misses:this.cacheMisses,modeled_cost_ms:this.modeledCostMs,blocking_reason:this.blockingReason,total_offered:this.totalOffered.toString(),total_reads:this.totalReads.toString(),total_writes:this.totalWrites.toString(),total_rejected:this.totalRejected.toString(),replica_commit:this.replicaCommit.toString(),replica_applied:this.replicaApplied.map(v=>v.toString()),max_replica_lag:this.maxLag.toString(),replica_rejected:this.replicaRejected,total_replica_rejected:this.totalReplicaRejected.toString()};}
}

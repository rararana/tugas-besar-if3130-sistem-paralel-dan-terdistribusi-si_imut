import { LogEntry } from "./LogEntry";
import { Snapshot, SnapshotManager } from "./Snapshot";
import { Address } from "../struct/Address";

export class LogCompaction {
  private static readonly COMPACTION_THRESHOLD = 100;

  private snapshotManager: SnapshotManager;
  private lastIncludedIndex: number;
  private lastIncludedTerm: number;

  constructor(nodeAddress: Address) {
    this.snapshotManager = new SnapshotManager(nodeAddress);
    this.lastIncludedIndex = 0;
    this.lastIncludedTerm = 0;

    // Load existing snapshot metadata on initialization
    const metadata = this.snapshotManager.loadMetadata();
    if (metadata) {
      this.lastIncludedIndex = metadata.lastIncludedIndex;
      this.lastIncludedTerm = metadata.lastIncludedTerm;
    }
  }


  public shouldCompact(logLength: number): boolean {
    const entriesBeyondSnapshot = logLength - this.lastIncludedIndex;
    return entriesBeyondSnapshot >= LogCompaction.COMPACTION_THRESHOLD;
  }

  /**
   * Create a snapshot and compact the log
   * @param lastAppliedIndex - The index up to which entries have been applied
   * @param log - The current log
   * @param kvStoreData - The current state of the KV store
   * @param clusterAddresses - The current cluster configuration
   * @returns The compacted log (with old entries removed)
   */
/**
   * Create a snapshot and compact the log
   */
  public createSnapshot(
    lastAppliedIndex: number,
    log: LogEntry[],
    kvStoreData: Map<string, string>,
    clusterAddresses: Address[]
  ): LogEntry[] {
    if (lastAppliedIndex === 0 || log.length === 0) {
      return log;
    }

    const lastAppliedEntry = log.find((entry) => entry.index === lastAppliedIndex);
    if (!lastAppliedEntry) {
      console.error(`Cannot find entry with index ${lastAppliedIndex} in log`);
      console.error(`Log entries: ${log.map(e => `[${e.index}:T${e.term}]`).join(', ')}`);
      return log;
    }

    const snapshot: Snapshot = {
      lastIncludedIndex: lastAppliedIndex,
      lastIncludedTerm: lastAppliedEntry.term,
      data: new Map(kvStoreData),
      clusterAddresses: [...clusterAddresses],
    };

    // Save snapshot to disk
    this.snapshotManager.saveSnapshot(snapshot);

    // Update metadata
    this.lastIncludedIndex = snapshot.lastIncludedIndex;
    this.lastIncludedTerm = snapshot.lastIncludedTerm;

    // Compact the log: keep only entries after lastIncludedIndex
    const compactedLog = log.filter(
      (entry) => entry.index > lastAppliedIndex
    );

    console.log(`[LogCompaction] Created snapshot: lastIncludedIndex=${lastAppliedIndex}, compacted ${log.length - compactedLog.length} entries`);

    return compactedLog;
  }

  /**
   * Load snapshot from disk and restore state
   */
  public loadSnapshot(): Snapshot | null {
    return this.snapshotManager.loadSnapshot();
  }

  /**
   * Get the last included index from the latest snapshot
   */
  public getLastIncludedIndex(): number {
    return this.lastIncludedIndex;
  }

  /**
   * Get the last included term from the latest snapshot
   */
  public getLastIncludedTerm(): number {
    return this.lastIncludedTerm;
  }

  /**
   * Check if a snapshot exists
   */
  public hasSnapshot(): boolean {
    return this.snapshotManager.hasSnapshot();
  }

  /**
   * Install a snapshot received from the leader
   * This is used when a follower is too far behind and needs a snapshot
   */
  public installSnapshot(snapshot: Snapshot): void {
    this.snapshotManager.saveSnapshot(snapshot);
    this.lastIncludedIndex = snapshot.lastIncludedIndex;
    this.lastIncludedTerm = snapshot.lastIncludedTerm;
  }

  /**
   * Get the snapshot manager instance
   */
  public getSnapshotManager(): SnapshotManager {
    return this.snapshotManager;
  }

  /**
   * Clear all snapshots (for testing purposes)
   */
  public clearSnapshots(): void {
    this.snapshotManager.clearSnapshots();
    this.lastIncludedIndex = 0;
    this.lastIncludedTerm = 0;
  }

  /**
   * Get snapshot metadata for debugging
   */
  public getSnapshotInfo(): {
    lastIncludedIndex: number;
    lastIncludedTerm: number;
    hasSnapshot: boolean;
  } {
    return {
      lastIncludedIndex: this.lastIncludedIndex,
      lastIncludedTerm: this.lastIncludedTerm,
      hasSnapshot: this.hasSnapshot(),
    };
  }

  /**
   * Reconstruct the full log by combining snapshot and remaining log entries
   * This is useful for understanding the complete state
   */
  public getEffectiveLogLength(currentLogLength: number): number {
    return this.lastIncludedIndex + currentLogLength;
  }
}

import * as fs from "fs";
import * as path from "path";
import { Address, addressToString } from "../struct/Address";

/**
 * Snapshot represents the state of the system at a specific point in the log
 */
export interface Snapshot {
  // The index of the last included log entry
  lastIncludedIndex: number;
  // The term of the last included log entry
  lastIncludedTerm: number;
  // The snapshot data (serialized KV store state)
  data: Map<string, string>;
  // Cluster configuration at the time of snapshot
  clusterAddresses: Address[];
}

/**
 * SnapshotMetadata contains metadata about a snapshot without the actual data
 */
export interface SnapshotMetadata {
  lastIncludedIndex: number;
  lastIncludedTerm: number;
  timestamp: number;
}

/**
 * Manages snapshot persistence and loading
 */
export class SnapshotManager {
  private dataDir: string;

  constructor(nodeAddress: Address) {
    // Create snapshot directory for this node
    const nodeId = addressToString(nodeAddress).replace(":", "_");
    this.dataDir = path.join(
      process.cwd(),
      "data",
      "snapshots",
      nodeId
    );
    this.ensureDataDir();
  }

  /**
   * Ensure the snapshot directory exists
   */
  private ensureDataDir(): void {
    if (!fs.existsSync(this.dataDir)) {
      fs.mkdirSync(this.dataDir, { recursive: true });
    }
  }

  /**
   * Save snapshot to persistent storage
   */
  public saveSnapshot(snapshot: Snapshot): void {
    const snapshotPath = path.join(this.dataDir, "snapshot.json");
    const tempPath = path.join(this.dataDir, "snapshot.tmp");

    // Convert Map to object for JSON serialization
    const serializedData = {
      lastIncludedIndex: snapshot.lastIncludedIndex,
      lastIncludedTerm: snapshot.lastIncludedTerm,
      data: Object.fromEntries(snapshot.data),
      clusterAddresses: snapshot.clusterAddresses,
    };

    // Write to temp file first, then rename (atomic operation)
    fs.writeFileSync(tempPath, JSON.stringify(serializedData, null, 2));
    fs.renameSync(tempPath, snapshotPath);

    // Also save metadata separately for quick access
    this.saveMetadata({
      lastIncludedIndex: snapshot.lastIncludedIndex,
      lastIncludedTerm: snapshot.lastIncludedTerm,
      timestamp: Date.now(),
    });
  }

  /**
   * Load snapshot from persistent storage
   */
  public loadSnapshot(): Snapshot | null {
    const snapshotPath = path.join(this.dataDir, "snapshot.json");

    if (!fs.existsSync(snapshotPath)) {
      return null;
    }

    try {
      const data = fs.readFileSync(snapshotPath, "utf-8");
      const parsed = JSON.parse(data);

      return {
        lastIncludedIndex: parsed.lastIncludedIndex,
        lastIncludedTerm: parsed.lastIncludedTerm,
        data: new Map(Object.entries(parsed.data)),
        clusterAddresses: parsed.clusterAddresses,
      };
    } catch (error) {
      console.error("Failed to load snapshot:", error);
      return null;
    }
  }

  /**
   * Save snapshot metadata
   */
  private saveMetadata(metadata: SnapshotMetadata): void {
    const metadataPath = path.join(this.dataDir, "metadata.json");
    fs.writeFileSync(metadataPath, JSON.stringify(metadata, null, 2));
  }

  /**
   * Load snapshot metadata
   */
  public loadMetadata(): SnapshotMetadata | null {
    const metadataPath = path.join(this.dataDir, "metadata.json");

    if (!fs.existsSync(metadataPath)) {
      return null;
    }

    try {
      const data = fs.readFileSync(metadataPath, "utf-8");
      return JSON.parse(data);
    } catch (error) {
      console.error("Failed to load snapshot metadata:", error);
      return null;
    }
  }

  /**
   * Delete all snapshots
   */
  public clearSnapshots(): void {
    const snapshotPath = path.join(this.dataDir, "snapshot.json");
    const metadataPath = path.join(this.dataDir, "metadata.json");

    if (fs.existsSync(snapshotPath)) {
      fs.unlinkSync(snapshotPath);
    }

    if (fs.existsSync(metadataPath)) {
      fs.unlinkSync(metadataPath);
    }
  }

  /**
   * Check if snapshot exists
   */
  public hasSnapshot(): boolean {
    const snapshotPath = path.join(this.dataDir, "snapshot.json");
    return fs.existsSync(snapshotPath);
  }

  /**
   * Get the data directory path
   */
  public getDataDir(): string {
    return this.dataDir;
  }
}

/**
 * Serialize snapshot for network transmission
 */
export function serializeSnapshot(snapshot: Snapshot): string {
  return JSON.stringify({
    lastIncludedIndex: snapshot.lastIncludedIndex,
    lastIncludedTerm: snapshot.lastIncludedTerm,
    data: Object.fromEntries(snapshot.data),
    clusterAddresses: snapshot.clusterAddresses,
  });
}

/**
 * Deserialize snapshot from network transmission
 */
export function deserializeSnapshot(data: string): Snapshot {
  const parsed = JSON.parse(data);
  return {
    lastIncludedIndex: parsed.lastIncludedIndex,
    lastIncludedTerm: parsed.lastIncludedTerm,
    data: new Map(Object.entries(parsed.data)),
    clusterAddresses: parsed.clusterAddresses,
  };
}

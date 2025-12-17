import { LogEntry, createLogEntry } from "./LogEntry";
import { Address, addressEquals } from "../struct/Address";

export interface ApplyMembershipRequest {
  nodeAddr: Address;
}

export interface ApplyMembershipResponse {
  status: "success" | "redirected" | "failed";
  leaderAddr?: Address | null;
  log?: LogEntry[];
  clusterAddrList?: Address[];
  message?: string;
}

// NEW: Configuration entry untuk joint consensus
export interface ConfigurationEntry {
  type: "C_old" | "C_old_new" | "C_new";
  addresses: Address[];
  oldAddresses?: Address[]; // For C_old_new (joint consensus)
}

export class MembershipManager {
  handleApplyMembership(
    request: ApplyMembershipRequest,
    isLeader: boolean,
    leaderAddr: Address | null,
    log: LogEntry[] = [],
    clusterAddrList: Address[] = []
  ): ApplyMembershipResponse {
    if (!isLeader) {
      if (!leaderAddr) {
        return {
          status: "failed",
          message: "no leader available",
        };
      }
      return {
        status: "redirected",
        leaderAddr,
      };
    }

    const nodeExists = clusterAddrList.some((addr) =>
      addressEquals(addr, request.nodeAddr)
    );

    let newClusterList: Address[];

    if (nodeExists) {
      console.log(
        `[MEMBERSHIP] Node ${request.nodeAddr.ip}:${request.nodeAddr.port} is rejoining cluster`
      );
      newClusterList = clusterAddrList;
    } else {
      console.log(
        `[MEMBERSHIP] New node ${request.nodeAddr.ip}:${request.nodeAddr.port} joining cluster`
      );
      newClusterList = [...clusterAddrList, request.nodeAddr];
    }

    return {
      status: "success",
      leaderAddr,
      log: [...log],
      clusterAddrList: newClusterList,
    };
  }

  // NEW: Create configuration log entry for joint consensus
  createConfigurationLogEntry(
    term: number,
    index: number,
    type: "C_old_new" | "C_new",
    newAddresses: Address[],
    oldAddresses?: Address[]
  ): LogEntry {
    const config: ConfigurationEntry = {
      type,
      addresses: newAddresses,
      oldAddresses: type === "C_old_new" ? oldAddresses : undefined,
    };

    return createLogEntry(term, `CONFIG:${JSON.stringify(config)}`, index);
  }

  // NEW: Parse configuration from log entry
  parseConfigurationEntry(command: string): ConfigurationEntry | null {
    if (!command.startsWith("CONFIG:")) {
      return null;
    }
    try {
      return JSON.parse(command.substring(7));
    } catch {
      return null;
    }
  }

  // NEW: Check if log entry is a configuration entry
  isConfigurationEntry(entry: LogEntry): boolean {
    return entry.command.startsWith("CONFIG:");
  }

  addMember(
    nodeAddr: Address,
    clusterAddrList: Address[]
  ): { success: boolean; clusterList: Address[]; message: string } {
    const nodeExists = clusterAddrList.some((addr) =>
      addressEquals(addr, nodeAddr)
    );

    if (nodeExists) {
      return {
        success: false,
        clusterList: clusterAddrList,
        message: "Node already in cluster",
      };
    }

    const newClusterList = [...clusterAddrList, nodeAddr];
    return {
      success: true,
      clusterList: newClusterList,
      message: `Node ${nodeAddr.ip}:${nodeAddr.port} added to cluster`,
    };
  }

  removeMember(
    nodeAddr: Address,
    clusterAddrList: Address[]
  ): { success: boolean; clusterList: Address[]; message: string } {
    const nodeIndex = clusterAddrList.findIndex((addr) =>
      addressEquals(addr, nodeAddr)
    );

    if (nodeIndex === -1) {
      return {
        success: false,
        clusterList: clusterAddrList,
        message: "Node not found in cluster",
      };
    }

    const newClusterList = clusterAddrList.filter(
      (_, idx) => idx !== nodeIndex
    );
    return {
      success: true,
      clusterList: newClusterList,
      message: `Node ${nodeAddr.ip}:${nodeAddr.port} removed from cluster`,
    };
  }

  getInitialSyncEntries(log: LogEntry[], startIndex: number = 0): LogEntry[] {
    if (startIndex >= log.length) {
      return [];
    }
    return log.slice(startIndex);
  }
}

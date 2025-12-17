import { LogEntry, isLogConsistent } from "./LogEntry";
import { Address } from "../struct/Address";

// structure response from followers
export interface AppendEntriesResponse {
  term: number;
  success: boolean;
  matchIndex?: number; // last index Ithat successfully to replicate
}

// structure request by leader to followers
export interface AppendEntriesRequest {
  term: number;
  leaderId: Address;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
}

export class ReplicationManager {
    private nextIndex: Map<string, number>; // next last index must send, map -> the node
    private matchIndex: Map<string, number>; //last index already confirm success
    private lastContact: Map<string, number>; // timestamp of last successful contact

    constructor() {
        this.nextIndex = new Map();
        this.matchIndex = new Map();
        this.lastContact = new Map();
    }

    //  if new leader or new node join
    initializeNode(nodeAddr: string, lastLogIndex: number): void {
        this.nextIndex.set(nodeAddr, lastLogIndex + 1); // assumption: follower up to date
        this.matchIndex.set(nodeAddr, 0);
        this.lastContact.set(nodeAddr, Date.now()); // Initialize contact time
    }

    // when new node become a leader
    resetAll(lastLogIndex: number): void {
        this.nextIndex.clear();
        this.matchIndex.clear();
        this.lastContact.clear();
    }

  // request for the follower, leader send (leader)
  createAppendEntriesRequest(
    nodeAddr: string,
    currentTerm: number,
    leaderId: Address,
    log: LogEntry[],
    commitIndex: number
  ): AppendEntriesRequest {
    const nextIdx = this.getNextIndex(nodeAddr) || 1; // log index that haven't own by follower
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm =
      prevLogIndex > 0 && prevLogIndex <= log.length
        ? log[prevLogIndex - 1].term
        : 0;

    //  get the entries that want to send
    const entries = nextIdx <= log.length ? log.slice(nextIdx - 1) : [];
    return {
      term: currentTerm,
      leaderId,
      prevLogIndex,
      prevLogTerm,
      entries,
      leaderCommit: commitIndex,
    };
  }

  // receive the packet n response (follower)
  handleAppendEntriesRequest(
    request: AppendEntriesRequest,
    currentTerm: number,
    log: LogEntry[]
  ): { log: LogEntry[]; response: AppendEntriesResponse } {
    const response: AppendEntriesResponse = {
      term: currentTerm,
      success: false,
    };

    // reject if leader term smaller
    if (request.term < currentTerm) {
      return { log, response };
    }

    // check log consistency
    if (!isLogConsistent(request.prevLogIndex, request.prevLogTerm, log)) {
      return { log, response };
    }

    // copy
    let newLog = [...log];

    // if there's conflicting entries, remove from prevLogIndex + 1 to back
    if (request.entries.length > 0 && request.prevLogIndex < newLog.length) {
      newLog = newLog.slice(0, request.prevLogIndex);
    }

    //append new entries
    for (const entry of request.entries) {
      newLog.push({
        term: entry.term,
        command: entry.command,
        index: entry.index, // index from leader
      });
    }

    response.success = true;
    response.matchIndex = request.prevLogIndex + request.entries.length;

    return { log: newLog, response };
  }

    //leader receive from follower (leader)
    handleAppendEntriesResponse(
        nodeAddr: string,
        response: AppendEntriesResponse,
        log: LogEntry[]
    ): boolean {
        if (response.success) {
            const matchIdx = response.matchIndex || 0;
            this.matchIndex.set(nodeAddr, matchIdx);
            this.nextIndex.set(nodeAddr, matchIdx + 1);
            this.lastContact.set(nodeAddr, Date.now()); // Update contact time on success
            return true;
        } else {
            // decrement next index n retry (happened when log not consistent)
            const currentNext = this.getNextIndex(nodeAddr) || 1;
            this.nextIndex.set(nodeAddr, Math.max(1, currentNext - 1));
            return false;
        }
    }

  // after send n receive, check if min 50%+1 ack
  calculateCommitIndex(
    currentCommitIndex: number,
    lastLogIndex: number,
    currentTerm: number,
    log: LogEntry[],
    peerCount: number,
    isJointConsensus: boolean = false,
    oldPeerCount?: number // For joint consensus
  ): number {
    if (!isJointConsensus) {
      // Normal case: single configuration
      const totalNodes = peerCount + 1;
      const minimumAck = Math.floor(totalNodes / 2) + 1;

      for (let n = lastLogIndex; n > currentCommitIndex; n--) {
        if (log[n - 1].term !== currentTerm) {
          continue;
        }

        let replicatedCount = 1;
        for (const matchIdx of this.matchIndex.values()) {
          if (matchIdx >= n) {
            replicatedCount++;
          }
        }

        if (replicatedCount >= minimumAck) {
          return n;
        }
      }
    } else {
      // Joint consensus: need majority in BOTH C_old and C_new
      const oldTotalNodes = (oldPeerCount || 0) + 1;
      const newTotalNodes = peerCount + 1;
      const oldMinimumAck = Math.floor(oldTotalNodes / 2) + 1;
      const newMinimumAck = Math.floor(newTotalNodes / 2) + 1;

      for (let n = lastLogIndex; n > currentCommitIndex; n--) {
        if (log[n - 1].term !== currentTerm) {
          continue;
        }

        let oldReplicatedCount = 1; // leader
        let newReplicatedCount = 1; // leader

        // Count matches in both configurations
        for (const matchIdx of this.matchIndex.values()) {
          if (matchIdx >= n) {
            oldReplicatedCount++;
            newReplicatedCount++;
          }
        }

        // Need majority in BOTH configurations
        if (
          oldReplicatedCount >= oldMinimumAck &&
          newReplicatedCount >= newMinimumAck
        ) {
          return n;
        }
      }
    }

    return currentCommitIndex;
  }

  getUnresponsiveFollowers(timeout: number): string[] {
    const now = Date.now();
    const unresponsive: string[] = [];
    for (const [nodeAddr, lastContactTime] of this.lastContact.entries()) {
        if (now - lastContactTime > timeout) {
            unresponsive.push(nodeAddr);
        }
    }
    return unresponsive;
  }

  removeNode(nodeAddr: string): void {
      this.nextIndex.delete(nodeAddr);
      this.matchIndex.delete(nodeAddr);
      this.lastContact.delete(nodeAddr);
  }

  getMatchIndex(nodeAddr: string): number {
    return this.matchIndex.get(nodeAddr) || 0;
  }

  getNextIndex(nodeAddr: string): number {
    return this.nextIndex.get(nodeAddr) || 1;
  }
}

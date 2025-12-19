import { LogEntry, isLogConsistent } from "./LogEntry";
import { Address } from "../struct/Address";

export interface AppendEntriesResponse {
    term: number;
    success: boolean;
    matchIndex?: number;
}

export interface AppendEntriesRequest {
    term: number;
    leaderId: Address;
    prevLogIndex: number;
    prevLogTerm: number;
    entries: LogEntry[];
    leaderCommit: number;
}

export class ReplicationManager {
    private nextIndex: Map<string, number>;
    private matchIndex: Map<string, number>;
    private lastContact: Map<string, number>;
    private lastSnapshotSent: Map<string, number>;

    constructor() {
        this.nextIndex = new Map();
        this.matchIndex = new Map();
        this.lastContact = new Map();
        this.lastSnapshotSent = new Map();
    }

    initializeNode(nodeAddr: string, lastLogIndex: number): void {
        this.nextIndex.set(nodeAddr, lastLogIndex + 1);
        this.matchIndex.set(nodeAddr, 0);
        this.lastContact.set(nodeAddr, Date.now());
    }

    resetAll(lastLogIndex: number): void {
        this.nextIndex.clear();
        this.matchIndex.clear();
        this.lastContact.clear();
        this.lastSnapshotSent.clear();
    }
    
    shouldSendSnapshot(nodeAddr: string, cooldownMs: number = 5000): boolean {
        const lastSent = this.lastSnapshotSent.get(nodeAddr);
        if (!lastSent) return true;
        return (Date.now() - lastSent) > cooldownMs;
    }
    
    markSnapshotSent(nodeAddr: string): void {
        this.lastSnapshotSent.set(nodeAddr, Date.now());
    }
    
    clearSnapshotSent(nodeAddr: string): void {
        this.lastSnapshotSent.delete(nodeAddr);
    }

    createAppendEntriesRequest(
        nodeAddr: string,
        currentTerm: number,
        leaderId: Address,
        log: LogEntry[],
        commitIndex: number,
        snapshotLastIndex: number = 0,
        snapshotLastTerm: number = 0
    ): AppendEntriesRequest {
        const nextIdx = this.getNextIndex(nodeAddr) || (snapshotLastIndex + 1);
        const prevLogIndex = nextIdx - 1;
        
        let prevLogTerm = 0;
        
        // Determine prevLogTerm
        if (prevLogIndex === snapshotLastIndex) {
            prevLogTerm = snapshotLastTerm;
        } else if (prevLogIndex > snapshotLastIndex) {
            // Find entry by index, not by array position
            const entry = log.find(e => e.index === prevLogIndex);
            if (entry) {
                prevLogTerm = entry.term;
            }
        }

        // Get entries starting from nextIdx
        let entries: LogEntry[] = [];
        if (nextIdx > snapshotLastIndex && log.length > 0) {
            entries = log.filter(e => e.index >= nextIdx);
        }
        
        return {
            term: currentTerm,
            leaderId,
            prevLogIndex,
            prevLogTerm,
            entries,
            leaderCommit: commitIndex,
        };
    }

    handleAppendEntriesRequest(
        request: AppendEntriesRequest,
        currentTerm: number,
        log: LogEntry[],
        snapshotLastIndex: number = 0,
        snapshotLastTerm: number = 0
    ): { log: LogEntry[]; response: AppendEntriesResponse } {
        const response: AppendEntriesResponse = {
            term: currentTerm,
            success: false,
        };

        if (request.term < currentTerm) {
            return { log, response };
        }

        // Check log consistency with snapshot support
        if (!isLogConsistent(
            request.prevLogIndex,
            request.prevLogTerm,
            log,
            snapshotLastIndex,
            snapshotLastTerm
        )) {
            return { log, response };
        }

        let newLog = [...log];

        // Remove conflicting entries
        if (request.entries.length > 0) {
            // Keep only entries before prevLogIndex
            newLog = newLog.filter(e => e.index <= request.prevLogIndex);
        }

        // Append new entries
        for (const entry of request.entries) {
            // Skip if we already have this entry with same term
            const existing = newLog.find(e => e.index === entry.index);
            if (!existing || existing.term !== entry.term) {
                // Remove this index and all after it, then add new entry
                newLog = newLog.filter(e => e.index < entry.index);
                newLog.push({
                    term: entry.term,
                    command: entry.command,
                    index: entry.index,
                });
            }
        }

        // Sort by index to maintain order
        newLog.sort((a, b) => a.index - b.index);

        response.success = true;
        response.matchIndex = request.prevLogIndex + request.entries.length;

        return { log: newLog, response };
    }

    handleAppendEntriesResponse(
        nodeAddr: string,
        response: AppendEntriesResponse,
        log: LogEntry[]
    ): boolean {
        if (response.success) {
            const matchIdx = response.matchIndex || 0;
            this.matchIndex.set(nodeAddr, matchIdx);
            this.nextIndex.set(nodeAddr, matchIdx + 1);
            this.lastContact.set(nodeAddr, Date.now());
            return true;
        } else {
            const currentNext = this.getNextIndex(nodeAddr) || 1;
            this.nextIndex.set(nodeAddr, Math.max(1, currentNext - 1));
            return false;
        }
    }

    calculateCommitIndex(
        currentCommitIndex: number,
        lastLogIndex: number,
        currentTerm: number,
        log: LogEntry[],
        peerCount: number,
        isJointConsensus: boolean = false,
        oldPeerCount?: number
    ): number {
        if (!isJointConsensus) {
            const totalNodes = peerCount + 1;
            const minimumAck = Math.floor(totalNodes / 2) + 1;

            for (let n = lastLogIndex; n > currentCommitIndex; n--) {
                // Find entry by index
                const entry = log.find(e => e.index === n);
                if (!entry || entry.term !== currentTerm) {
                    continue;
                }

                let replicatedCount = 1; // Leader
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
            const oldTotalNodes = (oldPeerCount || 0) + 1;
            const newTotalNodes = peerCount + 1;
            const oldMinimumAck = Math.floor(oldTotalNodes / 2) + 1;
            const newMinimumAck = Math.floor(newTotalNodes / 2) + 1;

            for (let n = lastLogIndex; n > currentCommitIndex; n--) {
                const entry = log.find(e => e.index === n);
                if (!entry || entry.term !== currentTerm) {
                    continue;
                }

                let oldReplicatedCount = 1;
                let newReplicatedCount = 1;

                for (const matchIdx of this.matchIndex.values()) {
                    if (matchIdx >= n) {
                        oldReplicatedCount++;
                        newReplicatedCount++;
                    }
                }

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
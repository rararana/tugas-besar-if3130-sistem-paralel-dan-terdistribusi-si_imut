export interface LogEntry {
    term: number;
    command: string;
    index: number;
}

export function createLogEntry(term: number, command: string, index: number): LogEntry {
    return {
        term,
        command,
        index
    };
}

/**
 * Check if log is consistent with leader's prevLogIndex and prevLogTerm
 * Now supports snapshot offset
 */
export function isLogConsistent(
    prevLogIndex: number,
    prevLogTerm: number,
    log: LogEntry[],
    lastIncludedIndex: number = 0,
    lastIncludedTerm: number = 0
): boolean {
    if (prevLogIndex === 0) return true;
    
    // Check if prevLogIndex is exactly the snapshot point
    if (prevLogIndex === lastIncludedIndex) {
        return prevLogTerm === lastIncludedTerm;
    }
    
    // Can't verify entries that are before snapshot
    if (prevLogIndex < lastIncludedIndex) {
        return false;
    }
    
    // Find entry in log by its index field (not array position)
    const entry = log.find(e => e.index === prevLogIndex);
    if (!entry) {
        return false;
    }
    
    return entry.term === prevLogTerm;
}

/**
 * Append new entry to log with correct index
 */
export function appendToLog(
    log: LogEntry[],
    term: number,
    command: string,
    lastIncludedIndex: number = 0
): LogEntry[] {
    // Calculate next index: either after last log entry or after snapshot
    let nextIndex: number;
    if (log.length > 0) {
        nextIndex = log[log.length - 1].index + 1;
    } else {
        nextIndex = lastIncludedIndex + 1;
    }
    
    const newEntry = createLogEntry(term, command, nextIndex);
    return [...log, newEntry];
}

/**
 * Get last log info considering snapshot
 */
export function getLastLogInfo(
    log: LogEntry[],
    lastIncludedIndex: number = 0,
    lastIncludedTerm: number = 0
): { term: number; index: number } {
    if (log.length === 0) {
        return { index: lastIncludedIndex, term: lastIncludedTerm };
    }
    const lastEntry = log[log.length - 1];
    return { term: lastEntry.term, index: lastEntry.index };
}
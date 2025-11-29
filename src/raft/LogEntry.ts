export interface LogEntry {
    // all the entries must have the term, command, n index, this is structure defenition for log item
    term: number; // each leader election, the term increases
    command: string;
    index: number; //position of entry
}

export function createLogEntry(term: number, command: string, index: number): LogEntry {
    return {
        term,
        command,
        index
    };
}

// compare log entry
export function isLogConsistent(
    prevLogIndex: number,
    prevLogTerm: number,
    log: LogEntry[]
): boolean {
    // always consistent
    if (prevLogIndex === 0) {
        return true;
    }
    // check
    if (prevLogIndex > log.length) {
        return false;
    }
    const entry = log[prevLogIndex - 1]; // log start from 1
    return entry.term === prevLogTerm && entry.index === prevLogIndex;
}

export function appendToLog(
    log: LogEntry[],
    term: number,
    command: string
): LogEntry[] {
    const nextIndex = log.length + 1;
    const newEntry = createLogEntry(term, command, nextIndex);
    return [...log, newEntry];
}

// for the election
export function getLastLogInfo(log: LogEntry[]): { term: number, index: number } {
    if (log.length === 0) {
        return { index: 0, term: 0 };
    }
    const lastEntry = log[log.length - 1];
    return { term: lastEntry.term, index: lastEntry.index };
}
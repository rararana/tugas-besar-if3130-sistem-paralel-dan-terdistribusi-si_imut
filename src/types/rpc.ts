import { Address } from '../struct/Address';
import { LogEntry } from '../raft/LogEntry';

export interface RequestVoteArgs {
    term: number;
    candidateId: Address;
    lastLogIndex: number;
    lastLogTerm: number;
}

export interface RequestVoteReply {
    term: number;
    voteGranted: boolean;
}

export interface AppendEntriesArgs {
    term: number;
    leaderId: Address;
    prevLogIndex: number;
    prevLogTerm: number;
    entries: LogEntry[];
    leaderCommit: number;
}

export interface AppendEntriesReply {
    term: number;
    success: boolean;
    matchIndex?: number;
}

export interface ClientExecuteArgs {
    command: string;
}

export interface ClientExecuteReply {
    success: boolean;
    result?: string;
    leaderAddress?: Address;
}

export interface RequestLogReply {
    success: boolean;
    log: LogEntry[];
    leaderAddress?: Address;
}

import { ConsensusState } from './ConsensusState';
import { LogEntry, isLogConsistent, getLastLogInfo } from './LogEntry';
import {
    RequestVoteArgs,
    RequestVoteReply,
    AppendEntriesArgs,
    AppendEntriesReply
} from '../types/rpc';

export class RPCHandler {
    private state: ConsensusState;
    private log: LogEntry[];
    private commitIndex: number;

    constructor(state: ConsensusState, log: LogEntry[]) {
        this.state = state;
        this.log = log;
        this.commitIndex = 0;
    }

    public handleRequestVote(args: RequestVoteArgs): RequestVoteReply {
        let currentTerm = this.state.getTerm();

        // Update term if candidate has higher term
        if (args.term > currentTerm) {
            this.state.setTerm(args.term);
            currentTerm = this.state.getTerm();  // Update local variable
        }

        // Reject if candidate term is lower
        if (args.term < currentTerm) {
            return {
                term: currentTerm,
                voteGranted: false
            };
        }

        const canVote = this.state.canVoteFor(args.candidateId);
        const logUpToDate = this.isLogUpToDate(args.lastLogIndex, args.lastLogTerm);

        if (canVote && logUpToDate) {
            this.state.setVotedFor(args.candidateId);
            return {
                term: currentTerm,
                voteGranted: true
            };
        }

        return {
            term: currentTerm,
            voteGranted: false
        };
    }

    public handleAppendEntries(args: AppendEntriesArgs): AppendEntriesReply {
        let currentTerm = this.state.getTerm();

        // Update term if leader has higher term
        if (args.term > currentTerm) {
            this.state.setTerm(args.term);
            currentTerm = this.state.getTerm();  // Update local variable
        }

        // Reject if leader term is lower
        if (args.term < currentTerm) {
            return {
                term: currentTerm,
                success: false
            };
        }

        // Valid leader - convert to follower and reset election timer
        this.state.convertToFollower(args.leaderId);

        const logConsistent = isLogConsistent(
            args.prevLogIndex,
            args.prevLogTerm,
            this.log
        );

        if (!logConsistent) {
            return {
                term: currentTerm,
                success: false
            };
        }

        if (args.entries.length > 0) {
            this.appendEntries(args.prevLogIndex, args.entries);
        }

        if (args.leaderCommit > this.commitIndex) {
            this.commitIndex = Math.min(
                args.leaderCommit,
                this.log.length
            );
        }

        return {
            term: currentTerm,
            success: true,
            matchIndex: args.prevLogIndex + args.entries.length
        };
    }

    private isLogUpToDate(candidateLastIndex: number, candidateLastTerm: number): boolean {
        const lastLog = getLastLogInfo(this.log);

        if (candidateLastTerm > lastLog.term) {
            return true;
        }

        if (candidateLastTerm === lastLog.term && candidateLastIndex >= lastLog.index) {
            return true;
        }

        return false;
    }

    private appendEntries(prevLogIndex: number, entries: LogEntry[]): void {
        let logIndex = prevLogIndex;

        for (const entry of entries) {
            if (logIndex < this.log.length) {
                const existingEntry = this.log[logIndex];
                if (existingEntry.term !== entry.term) {
                    this.log.splice(logIndex);
                    this.log.push(entry);
                }
            } else {
                this.log.push(entry);
            }
            logIndex++;
        }
    }

    public getCommitIndex(): number {
        return this.commitIndex;
    }

    public setCommitIndex(index: number): void {
        this.commitIndex = index;
    }

    // keep log reference in sync with RaftNode
    public updateLogReference(log: LogEntry[]): void {
        this.log = log;
    }
}

import { Address, addressEquals, addressToString } from '../struct/Address';
import { ConsensusState, NodeRole } from './ConsensusState';
import { RPCHandler } from './RPCHandler';
import { LogEntry, getLastLogInfo, appendToLog } from './LogEntry';
import {
    RequestVoteArgs,
    RequestVoteReply,
    AppendEntriesArgs,
    AppendEntriesReply,
    ClientExecuteReply,
    RequestLogReply
} from '../types/rpc';
import {
    TimerHandle,
    createElectionTimer,
    createHeartbeatTimer
} from '../utils/Timer';

export class RaftNode {
    private static readonly HEARTBEAT_INTERVAL = 1000;
    private static readonly ELECTION_TIMEOUT_MIN = 2000;
    private static readonly ELECTION_TIMEOUT_MAX = 3000;

    private address: Address;
    private state: ConsensusState;
    private rpcHandler: RPCHandler;
    private log: LogEntry[];
    private clusterAddresses: Address[];

    private electionTimer: TimerHandle | null;
    private heartbeatTimer: TimerHandle | null;

    private nextIndex: Map<string, number>;
    private matchIndex: Map<string, number>;

    private lastApplied: number;

    constructor(address: Address, clusterAddresses: Address[]) {
        this.address = address;
        this.state = new ConsensusState();
        this.log = [];
        this.clusterAddresses = clusterAddresses;
        this.rpcHandler = new RPCHandler(this.state, this.log);

        this.electionTimer = null;
        this.heartbeatTimer = null;

        this.nextIndex = new Map();
        this.matchIndex = new Map();

        this.lastApplied = 0;

        this.initializeAsFollower();
    }

    private initializeAsFollower(): void {
        this.state.convertToFollower(null);
        this.resetElectionTimer();
        this.logAction(`Initialized as FOLLOWER`);
    }

    public start(): void {
        this.logAction(`Starting RaftNode at ${addressToString(this.address)}`);
        this.resetElectionTimer();
    }

    private resetElectionTimer(): void {
        if (this.electionTimer) {
            this.electionTimer.clear();
        }

        this.electionTimer = createElectionTimer(
            () => this.onElectionTimeout(),
            RaftNode.ELECTION_TIMEOUT_MIN,
            RaftNode.ELECTION_TIMEOUT_MAX
        );
    }

    private onElectionTimeout(): void {
        if (this.state.isLeader()) {
            return;
        }

        this.logAction(`Election timeout - starting election`);
        this.startElection();
    }

    private startElection(): void {
        this.state.convertToCandidate();
        this.state.incrementTerm();
        this.state.setVotedFor(this.address);
        this.state.addVote(this.address);

        const currentTerm = this.state.getTerm();
        this.logAction(`Started election for term ${currentTerm}`);

        this.resetElectionTimer();

        this.requestVotesFromPeers();

        if (this.state.hasReceivedMajority(this.clusterAddresses.length)) {
            this.becomeLeader();
        }
    }

    private requestVotesFromPeers(): void {
        const lastLog = getLastLogInfo(this.log);
        const args: RequestVoteArgs = {
            term: this.state.getTerm(),
            candidateId: this.address,
            lastLogIndex: lastLog.index,
            lastLogTerm: lastLog.term
        };

        for (const peer of this.clusterAddresses) {
            if (addressEquals(peer, this.address)) {
                continue;
            }

            this.sendRequestVote(peer, args);
        }
    }

    private sendRequestVote(peer: Address, args: RequestVoteArgs): void {
        this.logAction(`Sending RequestVote to ${addressToString(peer)}`);
    }

    public handleRequestVoteReply(reply: RequestVoteReply, from: Address): void {
        if (reply.term > this.state.getTerm()) {
            this.state.setTerm(reply.term);
            this.resetElectionTimer();
            return;
        }

        if (!this.state.isCandidate()) {
            return;
        }

        if (reply.term !== this.state.getTerm()) {
            return;
        }

        if (reply.voteGranted) {
            this.state.addVote(from);
            this.logAction(
                `Received vote from ${addressToString(from)} (${this.state.getVoteCount()}/${this.clusterAddresses.length})`
            );

            if (this.state.hasReceivedMajority(this.clusterAddresses.length)) {
                this.becomeLeader();
            }
        }
    }

    private becomeLeader(): void {
        if (!this.state.isCandidate()) {
            return;
        }

        this.logAction(`Became LEADER for term ${this.state.getTerm()}`);
        this.state.convertToLeader();

        if (this.electionTimer) {
            this.electionTimer.clear();
            this.electionTimer = null;
        }

        this.initializeLeaderState();
        this.startHeartbeat();
    }

    private initializeLeaderState(): void {
        const lastLogIndex = this.log.length;

        for (const peer of this.clusterAddresses) {
            if (addressEquals(peer, this.address)) {
                continue;
            }

            const key = addressToString(peer);
            this.nextIndex.set(key, lastLogIndex + 1);
            this.matchIndex.set(key, 0);
        }
    }

    private startHeartbeat(): void {
        this.sendHeartbeats();

        this.heartbeatTimer = createHeartbeatTimer(
            () => this.sendHeartbeats(),
            RaftNode.HEARTBEAT_INTERVAL
        );
    }

    private sendHeartbeats(): void {
        if (!this.state.isLeader()) {
            if (this.heartbeatTimer) {
                this.heartbeatTimer.clear();
                this.heartbeatTimer = null;
            }
            return;
        }

        this.logAction(`Sending heartbeats`);

        for (const peer of this.clusterAddresses) {
            if (addressEquals(peer, this.address)) {
                continue;
            }

            this.sendAppendEntries(peer);
        }
    }

    private sendAppendEntries(peer: Address): void {
        const peerKey = addressToString(peer);
        const nextIdx = this.nextIndex.get(peerKey) || 1;

        let prevLogIndex = nextIdx - 1;
        let prevLogTerm = 0;

        if (prevLogIndex > 0 && prevLogIndex <= this.log.length) {
            prevLogTerm = this.log[prevLogIndex - 1].term;
        }

        const entries: LogEntry[] = [];
        if (nextIdx <= this.log.length) {
            for (let i = nextIdx - 1; i < this.log.length; i++) {
                entries.push(this.log[i]);
            }
        }

        const args: AppendEntriesArgs = {
            term: this.state.getTerm(),
            leaderId: this.address,
            prevLogIndex,
            prevLogTerm,
            entries,
            leaderCommit: this.rpcHandler.getCommitIndex()
        };

        this.logAction(`Sending AppendEntries to ${addressToString(peer)}`);
    }

    public handleAppendEntriesReply(
        reply: AppendEntriesReply,
        from: Address
    ): void {
        if (reply.term > this.state.getTerm()) {
            this.state.setTerm(reply.term);
            this.resetElectionTimer();
            return;
        }

        if (!this.state.isLeader()) {
            return;
        }

        const peerKey = addressToString(from);

        if (reply.success) {
            if (reply.matchIndex !== undefined) {
                this.matchIndex.set(peerKey, reply.matchIndex);
                this.nextIndex.set(peerKey, reply.matchIndex + 1);
            }

            this.updateCommitIndex();
        } else {
            const currentNext = this.nextIndex.get(peerKey) || 1;
            this.nextIndex.set(peerKey, Math.max(1, currentNext - 1));
        }
    }

    private updateCommitIndex(): void {
        const currentCommit = this.rpcHandler.getCommitIndex();

        for (let n = currentCommit + 1; n <= this.log.length; n++) {
            if (this.log[n - 1].term !== this.state.getTerm()) {
                continue;
            }

            let replicationCount = 1;

            for (const peer of this.clusterAddresses) {
                if (addressEquals(peer, this.address)) {
                    continue;
                }

                const peerKey = addressToString(peer);
                const matchIdx = this.matchIndex.get(peerKey) || 0;

                if (matchIdx >= n) {
                    replicationCount++;
                }
            }

            const majority = Math.floor(this.clusterAddresses.length / 2) + 1;

            if (replicationCount >= majority) {
                this.rpcHandler.setCommitIndex(n);
                this.logAction(`Updated commitIndex to ${n}`);
            }
        }
    }

    public requestVote(args: RequestVoteArgs): RequestVoteReply {
        this.logAction(
            `Received RequestVote from ${addressToString(args.candidateId)} for term ${args.term}`
        );

        const reply = this.rpcHandler.handleRequestVote(args);

        if (reply.voteGranted) {
            this.resetElectionTimer();
        }

        return reply;
    }

    public appendEntries(args: AppendEntriesArgs): AppendEntriesReply {
        this.logAction(
            `Received AppendEntries from ${addressToString(args.leaderId)} for term ${args.term}`
        );

        const reply = this.rpcHandler.handleAppendEntries(args);

        if (reply.success) {
            this.resetElectionTimer();
        }

        return reply;
    }

    public execute(command: string): ClientExecuteReply {
        if (!this.state.isLeader()) {
            return {
                success: false,
                leaderAddress: this.state.getLeaderId() || undefined
            };
        }

        const newLog = appendToLog(this.log, this.state.getTerm(), command);
        this.log = newLog;

        this.logAction(`Added command to log: ${command}`);

        return {
            success: true,
            result: 'OK'
        };
    }

    public requestLog(): RequestLogReply {
        if (!this.state.isLeader()) {
            return {
                success: false,
                log: [],
                leaderAddress: this.state.getLeaderId() || undefined
            };
        }

        return {
            success: true,
            log: [...this.log]
        };
    }

    public getRole(): NodeRole {
        return this.state.getRole();
    }

    public getTerm(): number {
        return this.state.getTerm();
    }

    public getLeaderId(): Address | null {
        return this.state.getLeaderId();
    }

    public getLog(): LogEntry[] {
        return [...this.log];
    }

    private logAction(message: string): void {
        const timestamp = new Date().toISOString().split('T')[1].substring(0, 8);
        const role = this.state.getRole();
        const term = this.state.getTerm();
        console.log(
            `[${addressToString(this.address)}] [${timestamp}] [${role}:T${term}] ${message}`
        );
    }

    public shutdown(): void {
        if (this.electionTimer) {
            this.electionTimer.clear();
        }
        if (this.heartbeatTimer) {
            this.heartbeatTimer.clear();
        }
        this.logAction('Shutting down');
    }
}

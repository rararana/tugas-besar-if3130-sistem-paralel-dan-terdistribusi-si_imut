import { Address, addressEquals, addressToString } from "../struct/Address";
import { ConsensusState, NodeRole } from "./ConsensusState";
import { ConfigurationEntry } from "./Membership";
import { RPCHandler } from "./RPCHandler";
import { LogEntry, getLastLogInfo, appendToLog } from "./LogEntry";
import {
  RequestVoteArgs,
  RequestVoteReply,
  AppendEntriesArgs,
  AppendEntriesReply,
  ClientExecuteReply,
  RequestLogReply,
} from "../types/rpc";
import {
  TimerHandle,
  createElectionTimer,
  createHeartbeatTimer,
} from "../utils/Timer";

// for log handling and replication
import { ReplicationManager } from "./Replication";
import {
  MembershipManager,
  ApplyMembershipRequest,
  ApplyMembershipResponse,
} from "./Membership";
import { KVStore } from "../app/KVStore";
import { CommandParser, Command } from "../app/Command";

export class RaftNode {
    private static readonly HEARTBEAT_INTERVAL = 1000;
    private static readonly ELECTION_TIMEOUT_MIN = 2000;
    private static readonly ELECTION_TIMEOUT_MAX = 4000;
    private static readonly FOLLOWER_INACTIVITY_TIMEOUT =
        RaftNode.HEARTBEAT_INTERVAL * 5;

  private address: Address;
  private state: ConsensusState;
  private rpcHandler: RPCHandler;
  private log: LogEntry[];
  private clusterAddresses: Address[];

  private electionTimer: TimerHandle | null;
  private heartbeatTimer: TimerHandle | null;

  private lastApplied: number;

    private replicationManager: ReplicationManager;
    private membershipManager: MembershipManager;
    private kvStore: KVStore;
    private isShuttingDown: boolean;

  constructor(address: Address, clusterAddresses: Address[], kvStore: KVStore) {
    this.address = address;
    this.state = new ConsensusState();
    this.log = [];
    this.clusterAddresses = clusterAddresses;
    this.rpcHandler = new RPCHandler(this.state, this.log);

    this.electionTimer = null;
    this.heartbeatTimer = null;

    this.lastApplied = 0;

        this.replicationManager = new ReplicationManager();
        this.membershipManager = new MembershipManager();
        this.kvStore = kvStore;
        this.isShuttingDown = false;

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

    // clusterAddresses only has peers, add 1 for self
    const totalNodes = this.clusterAddresses.length + 1;

    // For single-node cluster, become leader immediately
    if (totalNodes === 1) {
      this.becomeLeader();
      return;
    }

    this.requestVotesFromPeers();

    if (this.state.hasReceivedMajority(totalNodes)) {
      this.becomeLeader();
    }
  }

  private requestVotesFromPeers(): void {
    const lastLog = getLastLogInfo(this.log);
    const args: RequestVoteArgs = {
      term: this.state.getTerm(),
      candidateId: this.address,
      lastLogIndex: lastLog.index,
      lastLogTerm: lastLog.term,
    };

    for (const peer of this.clusterAddresses) {
      if (addressEquals(peer, this.address)) {
        continue;
      }

      this.sendRequestVote(peer, args);
    }
  }

  private async sendRequestVote(
    peer: Address,
    args: RequestVoteArgs
  ): Promise<void> {
    try {
      const url = `http://${peer.ip}:${peer.port}/requestVote`;
      const response = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(args),
      });

      if (response.ok) {
        const reply: RequestVoteReply = await response.json();
        this.handleRequestVoteReply(reply, peer);
      }
    } catch (error) {
      this.logAction(`Failed to send RequestVote to ${addressToString(peer)}`);
    }
  }

  public handleRequestVoteReply(reply: RequestVoteReply, from: Address): void {
    if (reply.term > this.state.getTerm()) {
      this.state.setTerm(reply.term);
      this.state.convertToFollower(null);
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
      const totalNodes = this.clusterAddresses.length + 1;
      this.logAction(
        `Received vote from ${addressToString(
          from
        )} (${this.state.getVoteCount()}/${totalNodes})`
      );

      if (this.state.hasReceivedMajority(totalNodes)) {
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

  // use ReplicationManager
  private initializeLeaderState(): void {
    const lastLogIndex = this.log.length;

    this.replicationManager.resetAll(lastLogIndex);

    for (const peer of this.clusterAddresses) {
      if (addressEquals(peer, this.address)) {
        continue;
      }

      const key = addressToString(peer);
      this.replicationManager.initializeNode(key, lastLogIndex);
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

        const unresponsive = this.replicationManager.getUnresponsiveFollowers(
            RaftNode.FOLLOWER_INACTIVITY_TIMEOUT
        );
        for (const nodeStr of unresponsive) {
            this.logAction(`Follower ${nodeStr} is unresponsive. Removing from cluster.`);
            const [ip, port] = nodeStr.split(':');
            this.removeMember({ ip, port: Number(port) });
        }
    }

  // use ReplicationManager
  private async sendAppendEntries(peer: Address): Promise<void> {
    const peerKey = addressToString(peer);

    const args = this.replicationManager.createAppendEntriesRequest(
      peerKey,
      this.state.getTerm(),
      this.address,
      this.log,
      this.rpcHandler.getCommitIndex()
    );

    try {
      const url = `http://${peer.ip}:${peer.port}/appendEntries`;
      const response = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(args),
      });

      if (response.ok) {
        const reply: AppendEntriesReply = await response.json();
        this.handleAppendEntriesReply(reply, peer);
      }
    } catch (error) {
      // network errors
    }
  }

  // use ReplicationManager
  public handleAppendEntriesReply(
    reply: AppendEntriesReply,
    from: Address
  ): void {
    if (reply.term > this.state.getTerm()) {
      this.state.setTerm(reply.term);
      this.state.convertToFollower(null);
      this.resetElectionTimer();
      return;
    }

    if (!this.state.isLeader()) {
      return;
    }

    const peerKey = addressToString(from);

    const shouldUpdateCommit =
      this.replicationManager.handleAppendEntriesResponse(
        peerKey,
        reply,
        this.log
      );

    if (shouldUpdateCommit) {
      this.logAction(`${peerKey} replicated up to ${reply.matchIndex}`);
      this.updateCommitIndex();
    } else {
      const nextIdx = this.replicationManager.getNextIndex(peerKey);
      this.logAction(`${peerKey} rejected, retrying with nextIndex=${nextIdx}`);
      this.sendAppendEntries(from);
    }
  }

  // use ReplicationManager
  private updateCommitIndex(): void {
    const currentCommit = this.rpcHandler.getCommitIndex();
    const isJoint = this.state.isInJointConsensus();

    let newCommitIndex: number;

    if (isJoint) {
      const jointAddresses = this.state.getJointClusterAddresses();
      const oldPeerCount = this.clusterAddresses.length;
      const newPeerCount = jointAddresses
        ? jointAddresses.length - 1
        : oldPeerCount;

      newCommitIndex = this.replicationManager.calculateCommitIndex(
        currentCommit,
        this.log.length,
        this.state.getTerm(),
        this.log,
        newPeerCount,
        true, // isJointConsensus
        oldPeerCount
      );
    } else {
      newCommitIndex = this.replicationManager.calculateCommitIndex(
        currentCommit,
        this.log.length,
        this.state.getTerm(),
        this.log,
        this.clusterAddresses.length,
        false
      );
    }

    if (newCommitIndex > currentCommit) {
      this.rpcHandler.setCommitIndex(newCommitIndex);
      this.logAction(
        `Updated commitIndex: ${currentCommit} -> ${newCommitIndex}`
      );
      this.applyCommittedEntries();
    }
  }

  // apply committed entries to KVStore
  private applyCommittedEntries(): void {
    const commitIndex = this.rpcHandler.getCommitIndex();

    while (this.lastApplied < commitIndex) {
      this.lastApplied++;
      const entry = this.log[this.lastApplied - 1];

      this.logAction(`Applying entry ${entry.index}: ${entry.command}`);

      // Check if this is a configuration entry
      const config = this.membershipManager.parseConfigurationEntry(
        entry.command
      );

      if (config) {
        this.applyConfigurationChange(config);
      } else {
        // Regular command - execute to KVStore
        const cmd = CommandParser.parse(entry.command);
        if (typeof cmd === "string") {
          this.logAction(`Failed to parse command: ${cmd}`);
        } else {
          const result = this.kvStore.execute(cmd);
          this.logAction(`Executed: ${entry.command} -> ${result}`);
        }
      }
    }
  }

  private applyConfigurationChange(config: ConfigurationEntry): void {
    if (config.type === "C_old_new") {
      // Start joint consensus
      this.state.startJointConsensus(config.addresses);
      this.logAction(
        `Entered joint consensus: C_old (${config.oldAddresses?.length}) + C_new (${config.addresses.length})`
      );

      // Initialize replication for new nodes
      for (const addr of config.addresses) {
        const key = addressToString(addr);
        if (!this.replicationManager.getNextIndex(key)) {
          this.replicationManager.initializeNode(key, this.log.length);
        }
      }
    } else if (config.type === "C_new") {
      // Finish joint consensus, move to new configuration
      this.clusterAddresses = config.addresses.filter(
        (addr) => !addressEquals(addr, this.address)
      );

      this.state.finishJointConsensus();
      this.logAction(
        `Transitioned to new configuration: ${config.addresses.length} nodes`
      );

      // Check if this node was removed
      const stillInCluster = config.addresses.some((addr) =>
        addressEquals(addr, this.address)
      );

      if (!stillInCluster) {
        this.logAction("This node has been removed from cluster");
        this.state.convertToFollower(null);
        // Could add graceful shutdown here
      }
    }
  }

  public requestVote(args: RequestVoteArgs): RequestVoteReply {
        if (this.isShuttingDown) {
            return {
                term: this.state.getTerm(),
                voteGranted: false
            };
        }

    this.logAction(
      `Received RequestVote from ${addressToString(
        args.candidateId
      )} for term ${args.term}`
    );

    const reply = this.rpcHandler.handleRequestVote(args);

    // Only reset election timer if we granted the vote
    if (reply.voteGranted) {
      this.resetElectionTimer();
    }

    return reply;
  }

  // use ReplicationManager
  public appendEntries(args: AppendEntriesArgs): AppendEntriesReply {
        if (this.isShuttingDown) {
            return {
                term: this.state.getTerm(),
                success: false,
                matchIndex: 0
            };
        }

    this.logAction(
      `Received AppendEntries from ${addressToString(args.leaderId)} for term ${
        args.term
      } (prevLogIndex=${args.prevLogIndex}, entries=${args.entries.length})`
    );

    if (args.term >= this.state.getTerm()) {
      this.state.setTerm(args.term);
      this.state.convertToFollower(args.leaderId);
    }

    const result = this.replicationManager.handleAppendEntriesRequest(
      args,
      this.state.getTerm(),
      this.log
    );

    if (result.response.success) {
      this.log = result.log;
      this.rpcHandler.updateLogReference(this.log);

      const currentCommit = this.rpcHandler.getCommitIndex();
      if (args.leaderCommit > currentCommit) {
        const newCommit = Math.min(args.leaderCommit, this.log.length);
        this.rpcHandler.setCommitIndex(newCommit);
        this.logAction(`Updated commitIndex from leader: ${newCommit}`);

        // Apply committed entries
        this.applyCommittedEntries();
      }

      this.resetElectionTimer();
    }

    return result.response;
  }

  public execute(command: string): ClientExecuteReply {
    if (!this.state.isLeader()) {
      return {
        success: false,
        leaderAddress: this.state.getLeaderId() || undefined,
      };
    }

    const parsed = CommandParser.parse(command);
    if (typeof parsed === "string") {
      return {
        success: true,
        result: parsed,
      };
    }

    if (
      parsed.operation === "GET" ||
      parsed.operation === "STRLN" ||
      parsed.operation === "PING"
    ) {
      const result = this.kvStore.execute(parsed);
      return {
        success: true,
        result: String(result),
      };
    }

    // Write commands (SET, DEL, APPEND) - append to log first
    this.log = appendToLog(this.log, this.state.getTerm(), command);
    this.rpcHandler.updateLogReference(this.log);
    const newEntry = this.log[this.log.length - 1];

    this.logAction(
      `Added command to log: index=${newEntry.index}, term=${newEntry.term}, cmd=${command}`
    );

    this.replicateToFollowers();

    const result = this.kvStore.execute(parsed);

    return {
      success: true,
      result: String(result),
    };
  }

  // trigger replication
  private async replicateToFollowers(): Promise<void> {
    for (const peer of this.clusterAddresses) {
      if (addressEquals(peer, this.address)) {
        continue;
      }
      this.sendAppendEntries(peer);
    }
  }

  public requestLog(): RequestLogReply {
    if (!this.state.isLeader()) {
      return {
        success: false,
        log: [],
        leaderAddress: this.state.getLeaderId() || undefined,
      };
    }

    return {
      success: true,
      log: [...this.log],
    };
  }

  // Membership Change Methods
  public applyMembership(
    request: ApplyMembershipRequest
  ): ApplyMembershipResponse {
    this.logAction(
      `Received apply membership from ${addressToString(request.nodeAddr)}`
    );

    const response = this.membershipManager.handleApplyMembership(
      request,
      this.state.isLeader(),
      this.state.getLeaderId(),
      this.log,
      this.clusterAddresses
    );

    if (response.status === "success") {
      // Check if node already exists in our cluster list
      const nodeKey = addressToString(request.nodeAddr);
      const nodeExists = this.clusterAddresses.some((addr) =>
        addressEquals(addr, request.nodeAddr)
      );

      if (!nodeExists) {
        // New node - add to cluster addresses
        this.clusterAddresses = response.clusterAddrList!;
        this.logAction(
          `Node ${nodeKey} added to cluster. Total nodes: ${
            this.clusterAddresses.length + 1
          }`
        );
      } else {
        // Rejoining node - keep existing cluster addresses
        this.logAction(
          `Node ${nodeKey} rejoining cluster. Total nodes: ${
            this.clusterAddresses.length + 1
          }`
        );
      }

      // Initialize/reinitialize replication state for the (re)joining node
      this.replicationManager.initializeNode(nodeKey, this.log.length);

      // Immediately send heartbeat with updated cluster info to (re)joining node
      this.sendAppendEntries(request.nodeAddr);

      // Also reinitialize existing nodes with updated cluster info
      for (const peer of this.clusterAddresses) {
        if (
          !addressEquals(peer, this.address) &&
          !addressEquals(peer, request.nodeAddr)
        ) {
          const peerKey = addressToString(peer);
          this.replicationManager.initializeNode(peerKey, this.log.length);
        }
      }
    }

    return response;
  }

  public addMember(nodeAddr: Address): { success: boolean; message: string } {
    if (!this.state.isLeader()) {
      return {
        success: false,
        message: `Not leader. Leader is ${addressToString(
          this.state.getLeaderId()!
        )}`,
      };
    }

    const result = this.membershipManager.addMember(
      nodeAddr,
      this.clusterAddresses
    );

    if (result.success) {
      this.clusterAddresses = result.clusterList;

      const nodeKey = addressToString(nodeAddr);
      this.replicationManager.initializeNode(nodeKey, this.log.length);

      this.logAction(result.message);
    }

    return result;
  }

  public removeMember(nodeAddr: Address): {
    success: boolean;
    message: string;
  } {
    if (!this.state.isLeader()) {
      return {
        success: false,
        message: `Not leader. Leader is ${addressToString(
          this.state.getLeaderId()!
        )}`,
      };
    }

    if (addressEquals(nodeAddr, this.address)) {
      return {
        success: false,
        message: "Cannot remove self from cluster",
      };
    }

    const result = this.membershipManager.removeMember(
      nodeAddr,
      this.clusterAddresses
    );

    if (result.success) {
      this.clusterAddresses = result.clusterList;
            // Clean up the node's state from replication tracking
      this.replicationManager.removeNode(addressToString(nodeAddr));
    }

    return result;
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

  public getClusterInfo(): {
    nodeAddress: string;
    role: NodeRole;
    term: number;
    clusterSize: number;
    clusterAddresses: string[];
    logLength: number;
    commitIndex: number;
    lastApplied: number;
  } {
    return {
      nodeAddress: addressToString(this.address),
      role: this.state.getRole(),
      term: this.state.getTerm(),
      clusterSize: this.clusterAddresses.length,
      clusterAddresses: this.clusterAddresses.map(addressToString),
      logLength: this.log.length,
      commitIndex: this.rpcHandler.getCommitIndex(),
      lastApplied: this.lastApplied,
    };
  }

  /**
   * Initialize follower state after joining an existing cluster.
   * Copies log/cluster list from leader and applies committed entries locally.
   */
  public bootstrapFromMembership(
    log: LogEntry[],
    clusterAddresses: Address[]
  ): void {
    this.log = [...log];
    this.rpcHandler.updateLogReference(this.log);
    this.clusterAddresses = [...clusterAddresses];

    // align term with last log term if higher
    const lastTerm =
      this.log.length > 0 ? this.log[this.log.length - 1].term : 0;
    if (lastTerm > this.state.getTerm()) {
      this.state.setTerm(lastTerm);
    }

    // commit everything we received and apply to KV store
    this.rpcHandler.setCommitIndex(this.log.length);
    this.lastApplied = 0;
    this.applyCommittedEntries();

    this.logAction(
      `Bootstrapped from membership. Log length=${this.log.length}, clusterSize=${this.clusterAddresses.length}`
    );
  }

  private logAction(message: string): void {
    const timestamp = new Date().toISOString().split("T")[1].substring(0, 8);
    const role = this.state.getRole();
    const term = this.state.getTerm();
    console.log(
      `[${addressToString(
        this.address
      )}] [${timestamp}] [${role}:T${term}] ${message}`
    );
  }

    public shutdown(): void {
        this.isShuttingDown = true;
        if (this.electionTimer) {
            this.electionTimer.clear();
        }
        if (this.heartbeatTimer) {
            this.heartbeatTimer.clear();
        }
        this.logAction('Shutting down');
    }
}

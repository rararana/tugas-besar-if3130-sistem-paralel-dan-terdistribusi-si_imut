import { Address, addressEquals } from "../struct/Address";

export enum NodeRole {
  FOLLOWER = "FOLLOWER",
  CANDIDATE = "CANDIDATE",
  LEADER = "LEADER",
}

export enum MembershipState {
  STABLE = "STABLE",
  JOINT = "JOINT",
  TRANSITIONING = "TRANSITIONING",
}

export class ConsensusState {
  private currentTerm: number;
  private votedFor: Address | null;
  private role: NodeRole;
  private leaderId: Address | null;
  private votesReceived: Set<string>;
  private membershipState: MembershipState;
  private jointClusterAddresses: Address[] | null;

  constructor() {
    this.currentTerm = 0;
    this.votedFor = null;
    this.role = NodeRole.FOLLOWER;
    this.leaderId = null;
    this.votesReceived = new Set();
  }

  public getTerm(): number {
    return this.currentTerm;
  }

  public setTerm(term: number): void {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
      this.convertToFollower(null);
    }
  }

  public incrementTerm(): void {
    this.currentTerm++;
    this.votedFor = null;
  }

  public getRole(): NodeRole {
    return this.role;
  }

  public isLeader(): boolean {
    return this.role === NodeRole.LEADER;
  }

  public isCandidate(): boolean {
    return this.role === NodeRole.CANDIDATE;
  }

  public isFollower(): boolean {
    return this.role === NodeRole.FOLLOWER;
  }

  public getVotedFor(): Address | null {
    return this.votedFor;
  }

  public setVotedFor(candidate: Address): void {
    this.votedFor = candidate;
  }

  public hasVotedInCurrentTerm(): boolean {
    return this.votedFor !== null;
  }

  public canVoteFor(candidate: Address): boolean {
    if (this.votedFor === null) {
      return true;
    }
    return addressEquals(this.votedFor, candidate);
  }

  public getLeaderId(): Address | null {
    return this.leaderId;
  }

  public setLeaderId(leader: Address | null): void {
    this.leaderId = leader;
  }

  public convertToFollower(leaderId: Address | null): void {
    this.role = NodeRole.FOLLOWER;
    this.leaderId = leaderId;
    this.votesReceived.clear();
  }

  public convertToCandidate(): void {
    this.role = NodeRole.CANDIDATE;
    this.leaderId = null;
    this.votesReceived.clear();
  }

  public convertToLeader(): void {
    this.role = NodeRole.LEADER;
    this.leaderId = null;
    this.votesReceived.clear();
  }

  public addVote(voterAddress: Address): void {
    const key = `${voterAddress.ip}:${voterAddress.port}`;
    this.votesReceived.add(key);
  }

  public getVoteCount(): number {
    return this.votesReceived.size;
  }

  public hasReceivedMajority(clusterSize: number): boolean {
    // clusterSize should be total nodes including self
    const majority = Math.floor(clusterSize / 2) + 1;
    return this.votesReceived.size >= majority;
  }

  public reset(): void {
    this.currentTerm = 0;
    this.votedFor = null;
    this.role = NodeRole.FOLLOWER;
    this.leaderId = null;
    this.votesReceived.clear();
  }

  public getMembershipState(): MembershipState {
    return this.membershipState;
  }

  public isInJointConsensus(): boolean {
    return this.membershipState === MembershipState.JOINT;
  }

  public startJointConsensus(newCluster: Address[]): void {
    this.membershipState = MembershipState.JOINT;
    this.jointClusterAddresses = newCluster;
  }

  public finishJointConsensus(): void {
    this.membershipState = MembershipState.STABLE;
    this.jointClusterAddresses = null;
  }

  public getJointClusterAddresses(): Address[] | null {
    return this.jointClusterAddresses;
  }
}

import {
  ConsensusState,
  NodeRole,
  MembershipState,
} from "../../src/raft/ConsensusState";
import { Address } from "../../src/struct/Address";

describe("ConsensusState", () => {
  let state: ConsensusState;

  const addr1: Address = { ip: "127.0.0.1", port: 1000 };
  const addr2: Address = { ip: "127.0.0.1", port: 2000 };
  const addr3: Address = { ip: "127.0.0.1", port: 3000 };

  beforeEach(() => {
    state = new ConsensusState();
  });

  describe("Initialization", () => {
    test("should initialize with default values", () => {
      expect(state.getTerm()).toBe(0);
      expect(state.getRole()).toBe(NodeRole.FOLLOWER);
      expect(state.getVotedFor()).toBeNull();
      expect(state.getLeaderId()).toBeNull();
      expect(state.getVoteCount()).toBe(0);
    });
  });

  describe("Term Management", () => {
    test("incrementTerm should increase term and reset votedFor", () => {
      state.setVotedFor(addr1);
      state.incrementTerm();

      expect(state.getTerm()).toBe(1);
      expect(state.getVotedFor()).toBeNull();
      expect(state.hasVotedInCurrentTerm()).toBe(false);
    });

    test("setTerm should update term if higher and reset state", () => {
      state.setVotedFor(addr1);
      state.convertToCandidate();

      state.setTerm(5);

      expect(state.getTerm()).toBe(5);
      expect(state.getVotedFor()).toBeNull();
      expect(state.isFollower()).toBe(true);
    });

    test("setTerm should NOT update if term is lower/equal", () => {
      state.setTerm(2);
      state.setVotedFor(addr1);
      state.setTerm(1);

      expect(state.getTerm()).toBe(2);
      expect(state.getVotedFor()).toEqual(addr1);
    });
  });

  describe("Role Transitions", () => {
    test("convertToCandidate should set role and clear leader", () => {
      state.setLeaderId(addr1);
      state.convertToCandidate();

      expect(state.isCandidate()).toBe(true);
      expect(state.getLeaderId()).toBeNull();
    });

    test("convertToLeader should set role", () => {
      state.convertToLeader();
      expect(state.isLeader()).toBe(true);
    });

    test("convertToFollower should set role and leader", () => {
      state.convertToCandidate();
      state.convertToFollower(addr1);

      expect(state.isFollower()).toBe(true);
      expect(state.getLeaderId()).toEqual(addr1);
    });
  });

  describe("Voting Logic", () => {
    test("canVoteFor should return true if not voted yet", () => {
      expect(state.canVoteFor(addr1)).toBe(true);
    });

    test("canVoteFor should return true if voting for same candidate", () => {
      state.setVotedFor(addr1);
      expect(state.canVoteFor(addr1)).toBe(true);
    });

    test("canVoteFor should return false if voting for different candidate", () => {
      state.setVotedFor(addr1);
      expect(state.canVoteFor(addr2)).toBe(false);
    });

    test("addVote should count unique votes", () => {
      state.addVote(addr1);
      state.addVote(addr1);
      state.addVote(addr2);

      expect(state.getVoteCount()).toBe(2);
    });
  });

  describe("Majority Calculation (Quorum)", () => {
    test("should calculate majority correctly for odd cluster size (3)", () => {
      state.addVote(addr1);
      expect(state.hasReceivedMajority(3)).toBe(false); // 1 vote < 2

      state.addVote(addr2);
      expect(state.hasReceivedMajority(3)).toBe(true); // 2 votes >= 2
    });

    test("should calculate majority correctly for even cluster size (4)", () => {
      state.addVote(addr1);
      state.addVote(addr2);
      expect(state.hasReceivedMajority(4)).toBe(false); // 2 votes < 3

      state.addVote(addr3);
      expect(state.hasReceivedMajority(4)).toBe(true); // 3 votes >= 3
    });

    test("should calculate majority correctly for single node (1)", () => {
      state.addVote(addr1);
      expect(state.hasReceivedMajority(1)).toBe(true);
    });
  });

  describe("Membership State", () => {
    test("should handle joint consensus transitions", () => {
      expect(state.getMembershipState()).toBeUndefined();

      state.startJointConsensus([addr1, addr2]);
      expect(state.isInJointConsensus()).toBe(true);
      expect(state.getJointClusterAddresses()).toHaveLength(2);

      state.finishJointConsensus();
      expect(state.isInJointConsensus()).toBe(false);
      expect(state.getMembershipState()).toBe(MembershipState.STABLE);
      expect(state.getJointClusterAddresses()).toBeNull();
    });
  });
});

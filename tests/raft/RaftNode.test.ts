import { RaftNode } from "../../src/raft/RaftNode";
import { KVStore } from "../../src/app/KVStore";
import { Address } from "../../src/struct/Address";
import { NodeRole } from "../../src/raft/ConsensusState";

// mock fetch global
global.fetch = jest.fn();

describe("RaftNode Integration", () => {
  let raftNode: RaftNode;
  let kvStore: KVStore;

  const selfAddr: Address = { ip: "127.0.0.1", port: 5000 };
  const peerAddr: Address = { ip: "127.0.0.1", port: 5001 };
  const cluster = [peerAddr];

  beforeEach(() => {
    // Reset fetch mock
    (global.fetch as jest.Mock).mockClear();
    jest.useFakeTimers();

    kvStore = new KVStore();
    raftNode = new RaftNode(selfAddr, cluster, kvStore);
  });

  afterEach(() => {
    raftNode.shutdown();
    jest.useRealTimers();
  });

  describe("Initialization", () => {
    test("should start as FOLLOWER", () => {
      raftNode.start();
      expect(raftNode.getRole()).toBe(NodeRole.FOLLOWER);
      expect(raftNode.getTerm()).toBe(0);
    });
  });

  describe("Election Process", () => {
    test("should start election on timeout", async () => {
      raftNode.start();

      (global.fetch as jest.Mock).mockResolvedValue({
        ok: true,
        json: async () => ({ term: 1, voteGranted: false }),
      });

      jest.advanceTimersByTime(3000);

      expect(raftNode.getRole()).toBe(NodeRole.CANDIDATE);
      expect(raftNode.getTerm()).toBe(1);
      expect(global.fetch).toHaveBeenCalledWith(
        expect.stringContaining("/requestVote"),
        expect.anything()
      );
    });

    test("should become LEADER if receives majority votes", async () => {
      raftNode.start();

      (global.fetch as jest.Mock).mockResolvedValue({
        ok: true,
        json: async () => ({ term: 1, voteGranted: true }),
      });

      jest.advanceTimersByTime(3000);

      await Promise.resolve();
      await Promise.resolve();

      expect(raftNode.getRole()).toBe(NodeRole.LEADER);

      jest.advanceTimersByTime(1000);
      expect(global.fetch).toHaveBeenCalledWith(
        expect.stringContaining("/appendEntries"),
        expect.anything()
      );
    });
  });

  describe("Replication & Execution", () => {
    test("Leader should append log and replicate when execute is called", async () => {
      raftNode["state"].setTerm(1);
      raftNode["state"].convertToLeader();

      (global.fetch as jest.Mock).mockResolvedValue({
        ok: true,
        json: async () => ({ term: 1, success: true, matchIndex: 1 }),
      });

      const response = raftNode.execute("SET x 10");

      expect(response.success).toBe(true);
      expect(raftNode.getLog()).toHaveLength(1);
      expect(raftNode.getLog()[0].command).toBe("SET x 10");

      expect(global.fetch).toHaveBeenCalled();
    });

    test("Follower should reject execute", () => {
      raftNode.start();

      const response = raftNode.execute("SET x 10");

      expect(response.success).toBe(false);
      expect(raftNode.getLog()).toHaveLength(0);
    });
  });

  describe("Heartbeat Handling", () => {
    test("Follower should reset timer upon receiving AppendEntries", () => {
      raftNode.start();
      const spy = jest.spyOn(raftNode as any, "resetElectionTimer");

      raftNode.appendEntries({
        term: 1,
        leaderId: peerAddr,
        prevLogIndex: 0,
        prevLogTerm: 0,
        entries: [],
        leaderCommit: 0,
      });

      expect(spy).toHaveBeenCalled();
      expect(raftNode.getTerm()).toBe(1);
      expect(raftNode.getLeaderId()).toEqual(peerAddr);
    });

    test("Candidate should step down if receives AppendEntries from valid Leader", () => {
      raftNode["state"].setTerm(2);
      raftNode["state"].convertToCandidate();

      raftNode.appendEntries({
        term: 3,
        leaderId: peerAddr,
        prevLogIndex: 0,
        prevLogTerm: 0,
        entries: [],
        leaderCommit: 0,
      });

      expect(raftNode.getRole()).toBe(NodeRole.FOLLOWER);
      expect(raftNode.getTerm()).toBe(3);
    });
  });
});

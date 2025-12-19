import { ReplicationManager } from "../../src/raft/Replication";
import { LogEntry } from "../../src/raft/LogEntry";
import { Address } from "../../src/struct/Address";

jest.mock("../../src/raft/LogEntry", () => ({
  isLogConsistent: jest.fn().mockReturnValue(true),
}));
import { isLogConsistent } from "../../src/raft/LogEntry";

describe("ReplicationManager", () => {
  let replicationManager: ReplicationManager;

  const leaderId: Address = { ip: "127.0.0.1", port: 5000 };
  const follower1 = "127.0.0.1:5001";
  const follower2 = "127.0.0.1:5002";

  const log: LogEntry[] = [
    { term: 1, command: "cmd1", index: 1 },
    { term: 1, command: "cmd2", index: 2 },
    { term: 2, command: "cmd3", index: 3 },
  ];

  beforeEach(() => {
    replicationManager = new ReplicationManager();
    replicationManager.initializeNode(follower1, 3);
    replicationManager.initializeNode(follower2, 3);
  });

  describe("Initialization", () => {
    test("initializeNode should set nextIndex to lastLogIndex + 1", () => {
      replicationManager.initializeNode("new-node", 10);
      expect(replicationManager.getNextIndex("new-node")).toBe(11);
      expect(replicationManager.getMatchIndex("new-node")).toBe(0);
    });

    test("resetAll should clear all maps", () => {
      replicationManager.resetAll(5);
      expect(replicationManager.getNextIndex(follower1)).toBe(1);
    });
  });

  describe("createAppendEntriesRequest", () => {
    test("should create request with correct entries based on nextIndex", () => {
      replicationManager["nextIndex"].set(follower1, 2);

      const request = replicationManager.createAppendEntriesRequest(
        follower1,
        2, // currentTerm
        leaderId,
        log,
        1 // commitIndex
      );

      expect(request.prevLogIndex).toBe(1);
      expect(request.prevLogTerm).toBe(1);
      expect(request.entries).toHaveLength(2);
      expect(request.entries[0].command).toBe("cmd2");
    });

    test("should handle empty entries (heartbeat)", () => {
      replicationManager["nextIndex"].set(follower1, 4);

      const request = replicationManager.createAppendEntriesRequest(
        follower1,
        2,
        leaderId,
        log,
        3
      );

      expect(request.entries).toHaveLength(0);
      expect(request.prevLogIndex).toBe(3);
    });
  });

  describe("handleAppendEntriesRequest (Follower side logic)", () => {
    test("should reject if term is lower", () => {
      const result = replicationManager.handleAppendEntriesRequest(
        {
          term: 1,
          leaderId,
          prevLogIndex: 0,
          prevLogTerm: 0,
          entries: [],
          leaderCommit: 0,
        },
        2,
        log
      );
      expect(result.response.success).toBe(false);
    });

    test("should reject if log inconsistent", () => {
      (isLogConsistent as jest.Mock).mockReturnValueOnce(false);

      const result = replicationManager.handleAppendEntriesRequest(
        {
          term: 2,
          leaderId,
          prevLogIndex: 99,
          prevLogTerm: 1,
          entries: [],
          leaderCommit: 0,
        },
        2,
        log
      );
      expect(result.response.success).toBe(false);
    });

    test("should append new entries and update matchIndex", () => {
      (isLogConsistent as jest.Mock).mockReturnValue(true);
      const newEntry = { term: 2, command: "new", index: 4 };

      const result = replicationManager.handleAppendEntriesRequest(
        {
          term: 2,
          leaderId,
          prevLogIndex: 3,
          prevLogTerm: 2,
          entries: [newEntry],
          leaderCommit: 0,
        },
        2,
        log
      );

      expect(result.response.success).toBe(true);
      expect(result.response.matchIndex).toBe(4);
      expect(result.log).toHaveLength(4);
      expect(result.log[3].command).toBe("new");
    });

    test("should truncate conflict entries", () => {
      const conflictEntry = { term: 3, command: "conflict", index: 2 };

      const result = replicationManager.handleAppendEntriesRequest(
        {
          term: 3,
          leaderId,
          prevLogIndex: 1,
          prevLogTerm: 1,
          entries: [conflictEntry],
          leaderCommit: 0,
        },
        3,
        log
      );

      expect(result.log).toHaveLength(2);
      expect(result.log[1].command).toBe("conflict");
    });
  });

  describe("handleAppendEntriesResponse (Leader side logic)", () => {
    test("should update matchIndex and nextIndex on success", () => {
      const success = replicationManager.handleAppendEntriesResponse(
        follower1,
        { term: 2, success: true, matchIndex: 5 },
        log
      );

      expect(success).toBe(true);
      expect(replicationManager.getMatchIndex(follower1)).toBe(5);
      expect(replicationManager.getNextIndex(follower1)).toBe(6);
    });

    test("should decrement nextIndex on failure (log inconsistency)", () => {
      replicationManager.initializeNode(follower1, 3);

      const success = replicationManager.handleAppendEntriesResponse(
        follower1,
        { term: 2, success: false }, // Failure
        log
      );

      expect(success).toBe(false);
      expect(replicationManager.getNextIndex(follower1)).toBe(3);
    });
  });

  describe("calculateCommitIndex", () => {
    test("should commit if majority replicated (Odd cluster)", () => {
      // Cluster size 3 (Leader + 2 Followers). Majority = 2.
      replicationManager["matchIndex"].set(follower1, 3);
      replicationManager["matchIndex"].set(follower2, 0);

      const newCommit = replicationManager.calculateCommitIndex(
        0,
        3,
        2,
        log,
        2,
        false
      );

      // Replicated count: Leader (1) + Follower1 (1) = 2. Majority met.
      expect(newCommit).toBe(3);
    });

    test("should NOT commit if majority NOT met", () => {
      // Cluster size 3. Majority = 2.
      replicationManager["matchIndex"].set(follower1, 0);
      replicationManager["matchIndex"].set(follower2, 0);

      const newCommit = replicationManager.calculateCommitIndex(
        0,
        3,
        2,
        log,
        2,
        false
      );

      expect(newCommit).toBe(0);
    });

    test("should NOT commit entry from previous term directly", () => {
      replicationManager["matchIndex"].set(follower1, 2);
      replicationManager["matchIndex"].set(follower2, 2);

      const newCommit = replicationManager.calculateCommitIndex(
        0,
        2,
        2,
        log,
        2
      );

      expect(newCommit).toBe(0);
    });
  });
});

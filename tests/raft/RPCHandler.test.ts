import { RPCHandler } from "../../src/raft/RPCHandler";
import { ConsensusState } from "../../src/raft/ConsensusState";
import { LogEntry, createLogEntry } from "../../src/raft/LogEntry";
import { Address } from "../../src/struct/Address";

describe("RPCHandler", () => {
  let rpcHandler: RPCHandler;
  let state: ConsensusState;
  let log: LogEntry[];

  const candidateId: Address = { ip: "127.0.0.1", port: 5001 };
  const leaderId: Address = { ip: "127.0.0.1", port: 5002 };
  const otherId: Address = { ip: "127.0.0.1", port: 5003 };

  beforeEach(() => {
    state = new ConsensusState();
    log = [];
    state.setTerm(1);
    rpcHandler = new RPCHandler(state, log);
  });

  describe("handleRequestVote", () => {
    test("should reject vote if candidate term is lower", () => {
      state.setTerm(2);

      const response = rpcHandler.handleRequestVote({
        term: 1,
        candidateId: candidateId,
        lastLogIndex: 0,
        lastLogTerm: 0,
      });

      expect(response.voteGranted).toBe(false);
      expect(response.term).toBe(2);
    });

    test("should update term if candidate term is higher", () => {
      state.setTerm(1);

      const response = rpcHandler.handleRequestVote({
        term: 3,
        candidateId: candidateId,
        lastLogIndex: 0,
        lastLogTerm: 0,
      });

      expect(state.getTerm()).toBe(3);
      // Should grant because log is up to date (empty) and not voted yet
      expect(response.voteGranted).toBe(true);
    });

    test("should reject if already voted for someone else in same term", () => {
      state.setTerm(2);
      state.setVotedFor(otherId);

      const response = rpcHandler.handleRequestVote({
        term: 2,
        candidateId: candidateId,
        lastLogIndex: 0,
        lastLogTerm: 0,
      });

      expect(response.voteGranted).toBe(false);
    });

    test("should reject if candidate log is not up-to-date (term mismatch)", () => {
      state.setTerm(2);
      log.push(createLogEntry(2, "cmd", 1));
      rpcHandler.updateLogReference(log);

      const response = rpcHandler.handleRequestVote({
        term: 3,
        candidateId: candidateId,
        lastLogIndex: 1,
        lastLogTerm: 1,
      });

      expect(response.voteGranted).toBe(false);
    });

    test("should reject if candidate log is not up-to-date (length mismatch)", () => {
      state.setTerm(2);
      log.push(createLogEntry(2, "cmd1", 1));
      log.push(createLogEntry(2, "cmd2", 2));
      rpcHandler.updateLogReference(log);

      const response = rpcHandler.handleRequestVote({
        term: 3,
        candidateId: candidateId,
        lastLogIndex: 1,
        lastLogTerm: 2,
      });

      expect(response.voteGranted).toBe(false);
    });

    test("should grant vote if criteria met", () => {
      state.setTerm(1);

      const response = rpcHandler.handleRequestVote({
        term: 2,
        candidateId: candidateId,
        lastLogIndex: 0,
        lastLogTerm: 0,
      });

      expect(response.voteGranted).toBe(true);
      expect(state.getVotedFor()).toEqual(candidateId);
    });
  });

  describe("handleAppendEntries", () => {
    test("should reject if leader term is lower", () => {
      state.setTerm(2);

      const response = rpcHandler.handleAppendEntries({
        term: 1,
        leaderId: leaderId,
        prevLogIndex: 0,
        prevLogTerm: 0,
        entries: [],
        leaderCommit: 0,
      });

      expect(response.success).toBe(false);
      expect(response.term).toBe(2);
    });

    test("should accept heartbeat and update term if leader term is higher", () => {
      state.setTerm(1);

      const response = rpcHandler.handleAppendEntries({
        term: 2,
        leaderId: leaderId,
        prevLogIndex: 0,
        prevLogTerm: 0,
        entries: [],
        leaderCommit: 0,
      });

      expect(state.getTerm()).toBe(2);
      expect(state.getLeaderId()).toEqual(leaderId);
      expect(response.success).toBe(true);
    });

    test("should reject if log inconsistent (prevLogIndex mismatch)", () => {
      state.setTerm(1);

      const response = rpcHandler.handleAppendEntries({
        term: 1,
        leaderId: leaderId,
        prevLogIndex: 5,
        prevLogTerm: 1,
        entries: [],
        leaderCommit: 0,
      });

      expect(response.success).toBe(false);
    });

    test("should reject if log inconsistent (prevLogTerm mismatch)", () => {
      state.setTerm(2);
      log.push(createLogEntry(1, "cmd1", 1));
      rpcHandler.updateLogReference(log);

      const response = rpcHandler.handleAppendEntries({
        term: 2,
        leaderId: leaderId,
        prevLogIndex: 1,
        prevLogTerm: 2, // local is term 1
        entries: [],
        leaderCommit: 0,
      });

      expect(response.success).toBe(false);
    });

    test("should append new entries", () => {
      state.setTerm(1);

      const newEntries = [createLogEntry(1, "cmd1", 1)];

      const response = rpcHandler.handleAppendEntries({
        term: 1,
        leaderId: leaderId,
        prevLogIndex: 0,
        prevLogTerm: 0,
        entries: newEntries,
        leaderCommit: 0,
      });

      expect(response.success).toBe(true);
      expect(log.length).toBe(1);
      expect(log[0].command).toBe("cmd1");
      expect(response.matchIndex).toBe(1);
    });

    test("should handle conflict by deleting existing entries", () => {
      state.setTerm(2);
      log.push(createLogEntry(1, "cmd1", 1));
      log.push(createLogEntry(1, "cmd2", 2)); // conflicts
      rpcHandler.updateLogReference(log);

      const entries = [createLogEntry(2, "cmd2-new", 2)];

      const response = rpcHandler.handleAppendEntries({
        term: 2,
        leaderId: leaderId,
        prevLogIndex: 1,
        prevLogTerm: 1,
        entries: entries,
        leaderCommit: 0,
      });

      expect(response.success).toBe(true);
      expect(log.length).toBe(2);
      expect(log[1].term).toBe(2);
      expect(log[1].command).toBe("cmd2-new");
    });

    test("should update commitIndex based on leaderCommit", () => {
      state.setTerm(1);
      log.push(createLogEntry(1, "cmd1", 1));
      log.push(createLogEntry(1, "cmd2", 2));
      rpcHandler.updateLogReference(log);

      rpcHandler.handleAppendEntries({
        term: 1,
        leaderId: leaderId,
        prevLogIndex: 2,
        prevLogTerm: 1,
        entries: [],
        leaderCommit: 1,
      });

      expect(rpcHandler.getCommitIndex()).toBe(1);

      rpcHandler.handleAppendEntries({
        term: 1,
        leaderId: leaderId,
        prevLogIndex: 2,
        prevLogTerm: 1,
        entries: [],
        leaderCommit: 5,
      });

      expect(rpcHandler.getCommitIndex()).toBe(2);
    });
  });
});

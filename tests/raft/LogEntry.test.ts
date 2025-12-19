import {
  createLogEntry,
  isLogConsistent,
  appendToLog,
  getLastLogInfo,
  LogEntry,
} from "../../src/raft/LogEntry";

describe("LogEntry", () => {
  const entry1 = createLogEntry(1, "cmd1", 1);
  const entry2 = createLogEntry(1, "cmd2", 2);
  const entry3 = createLogEntry(2, "cmd3", 3);
  const testLog: LogEntry[] = [entry1, entry2, entry3];

  describe("createLogEntry", () => {
    test("should create object with correct structure", () => {
      const entry = createLogEntry(5, "SET x 10", 100);
      expect(entry).toEqual({
        term: 5,
        command: "SET x 10",
        index: 100,
      });
    });
  });

  describe("isLogConsistent", () => {
    test("should always return true if prevLogIndex is 0 (base case)", () => {
      expect(isLogConsistent(0, 0, [])).toBe(true);
      expect(isLogConsistent(0, 0, testLog)).toBe(true);
    });

    test("should return false if prevLogIndex is out of bounds", () => {
      expect(isLogConsistent(4, 2, testLog)).toBe(false);
      expect(isLogConsistent(5, 2, testLog)).toBe(false);
    });

    test("should return true if term and index match", () => {
      expect(isLogConsistent(2, 1, testLog)).toBe(true);
      expect(isLogConsistent(3, 2, testLog)).toBe(true);
    });

    test("should return false if index exists but term mismatches", () => {
      expect(isLogConsistent(3, 1, testLog)).toBe(false);
      expect(isLogConsistent(2, 99, testLog)).toBe(false);
    });
  });

  describe("appendToLog", () => {
    test("should append entry with correct incremented index", () => {
      const initialLog = [entry1];
      const newLog = appendToLog(initialLog, 2, "cmd-new");

      expect(newLog).toHaveLength(2);
      expect(newLog[1].index).toBe(2);
      expect(newLog[1].command).toBe("cmd-new");
    });

    test("should not mutate original log array", () => {
      const initialLog = [entry1];
      const newLog = appendToLog(initialLog, 2, "cmd");

      expect(initialLog).toHaveLength(1);
      expect(newLog).toHaveLength(2);
      expect(initialLog).not.toBe(newLog);
    });
  });

  describe("getLastLogInfo", () => {
    test("should return {0, 0} for empty log", () => {
      expect(getLastLogInfo([])).toEqual({ term: 0, index: 0 });
    });

    test("should return correct info for non-empty log", () => {
      expect(getLastLogInfo(testLog)).toEqual({ term: 2, index: 3 });
    });
  });
});

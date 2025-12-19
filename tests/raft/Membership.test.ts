import { MembershipManager } from "../../src/raft/Membership";
import { Address } from "../../src/struct/Address";
import { LogEntry } from "../../src/raft/LogEntry";

const createMockLogEntry = (
  term: number,
  command: string,
  index: number
): LogEntry => ({
  term,
  command,
  index,
});

describe("MembershipManager", () => {
  let membershipManager: MembershipManager;

  const leaderAddr: Address = { ip: "127.0.0.1", port: 5001 };
  const followerAddr: Address = { ip: "127.0.0.1", port: 5002 };
  const newNodeAddr: Address = { ip: "127.0.0.1", port: 5003 };

  beforeEach(() => {
    membershipManager = new MembershipManager();
  });

  describe("handleApplyMembership", () => {
    test("should redirect to leader if current node is not leader", () => {
      const response = membershipManager.handleApplyMembership(
        { nodeAddr: newNodeAddr },
        false, // isLeader
        leaderAddr,
        [],
        [leaderAddr, followerAddr]
      );

      expect(response.status).toBe("redirected");
      expect(response.leaderAddr).toEqual(leaderAddr);
    });

    test("should return failed status if not leader and no leader known", () => {
      const response = membershipManager.handleApplyMembership(
        { nodeAddr: newNodeAddr },
        false, // isLeader
        null, // No leader known
        [],
        [followerAddr]
      );

      expect(response.status).toBe("failed");
      expect(response.message).toContain("no leader available");
    });

    test("should add new node if current node is leader", () => {
      const currentCluster = [leaderAddr, followerAddr];
      const mockLog: LogEntry[] = [createMockLogEntry(1, "cmd1", 1)];

      const response = membershipManager.handleApplyMembership(
        { nodeAddr: newNodeAddr },
        true, // isLeader
        leaderAddr,
        mockLog,
        currentCluster
      );

      expect(response.status).toBe("success");
      expect(response.clusterAddrList).toHaveLength(3);
      expect(response.clusterAddrList).toContainEqual(newNodeAddr);
      expect(response.log).toEqual(mockLog);
    });

    test("should handle rejoining node (node already exists)", () => {
      const currentCluster = [leaderAddr, followerAddr];

      const response = membershipManager.handleApplyMembership(
        { nodeAddr: followerAddr },
        true,
        leaderAddr,
        [],
        currentCluster
      );

      expect(response.status).toBe("success");
      expect(response.clusterAddrList).toHaveLength(2);
    });
  });

  describe("Configuration Log Entries", () => {
    test("should create valid C_new configuration entry", () => {
      const newAddresses = [leaderAddr, newNodeAddr];
      const entry = membershipManager.createConfigurationLogEntry(
        2,
        10,
        "C_new",
        newAddresses
      );

      expect(entry.term).toBe(2);
      expect(entry.index).toBe(10);
      expect(entry.command).toContain("CONFIG:");

      const parsed = JSON.parse(entry.command.substring(7));
      expect(parsed.type).toBe("C_new");
      expect(parsed.addresses).toHaveLength(2);
    });

    test("should identify configuration entries correctly", () => {
      const configEntry = createMockLogEntry(1, 'CONFIG:{"type":"C_new"}', 1);
      const normalEntry = createMockLogEntry(1, "SET x y", 1);

      expect(membershipManager.isConfigurationEntry(configEntry)).toBe(true);
      expect(membershipManager.isConfigurationEntry(normalEntry)).toBe(false);
    });

    test("should parse valid configuration command", () => {
      const command = 'CONFIG:{"type":"C_new", "addresses": []}';
      const result = membershipManager.parseConfigurationEntry(command);

      expect(result).not.toBeNull();
      expect(result?.type).toBe("C_new");
    });

    test("should return null for invalid configuration command", () => {
      expect(membershipManager.parseConfigurationEntry("SET x y")).toBeNull();
      expect(
        membershipManager.parseConfigurationEntry("CONFIG:{invalid_json")
      ).toBeNull();
    });
  });

  describe("Member Management (add/remove)", () => {
    test("addMember should add node successfully", () => {
      const initialCluster = [leaderAddr];
      const result = membershipManager.addMember(newNodeAddr, initialCluster);

      expect(result.success).toBe(true);
      expect(result.clusterList).toHaveLength(2);
      expect(result.clusterList).toContainEqual(newNodeAddr);
    });

    test("addMember should fail if node already exists", () => {
      const initialCluster = [leaderAddr];
      const result = membershipManager.addMember(leaderAddr, initialCluster);

      expect(result.success).toBe(false);
      expect(result.clusterList).toHaveLength(1);
    });

    test("removeMember should remove node successfully", () => {
      const initialCluster = [leaderAddr, followerAddr];
      const result = membershipManager.removeMember(
        followerAddr,
        initialCluster
      );

      expect(result.success).toBe(true);
      expect(result.clusterList).toHaveLength(1);
      expect(result.clusterList[0]).toEqual(leaderAddr);
    });

    test("removeMember should fail if node does not exist", () => {
      const initialCluster = [leaderAddr];
      const result = membershipManager.removeMember(
        newNodeAddr,
        initialCluster
      );

      expect(result.success).toBe(false);
      expect(result.clusterList).toHaveLength(1);
    });
  });

  describe("getInitialSyncEntries", () => {
    test("should slice log correctly based on start index", () => {
      const log = [
        createMockLogEntry(1, "cmd1", 1),
        createMockLogEntry(1, "cmd2", 2),
        createMockLogEntry(2, "cmd3", 3),
      ];

      const entries = membershipManager.getInitialSyncEntries(log, 1);
      expect(entries).toHaveLength(2);
      expect(entries[0].command).toBe("cmd2");
    });

    test("should return empty if start index is out of bounds", () => {
      const log = [createMockLogEntry(1, "cmd1", 1)];
      const entries = membershipManager.getInitialSyncEntries(log, 5);
      expect(entries).toHaveLength(0);
    });
  });
});

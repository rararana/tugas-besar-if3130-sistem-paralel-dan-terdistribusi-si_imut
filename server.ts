import express, { Request, Response } from "express";
import { RaftNode } from "./src/raft/RaftNode";
import { KVStore } from "./src/app/KVStore";
import { Address, createAddress, addressToString } from "./src/struct/Address";
import {
  RequestVoteArgs,
  AppendEntriesArgs,
  ClientExecuteArgs,
} from "./src/types/rpc";
import {
  ApplyMembershipRequest,
  ApplyMembershipResponse,
} from "./src/raft/Membership";
import * as fs from "fs";
import * as path from "path";

// Load cluster configuration from file
function loadClusterConfig(configPath: string): Address[] {
  try {
    const configFile = fs.readFileSync(configPath, 'utf-8');
    const config = JSON.parse(configFile);
    return config.nodes.map((node: any) => createAddress(node.ip, node.port));
  } catch (error) {
    console.error(`Failed to load cluster config from ${configPath}:`, error);
    return [];
  }
}

async function main() {
  const args = process.argv.slice(2);
  if (args.length < 2) {
    console.error("Usage:");
    console.error("  Mode 1 (Predefined cluster - hardcoded):");
    console.error("    ts-node server.ts <IP> <PORT> --cluster");
    console.error("  Mode 2 (Predefined cluster - from file):");
    console.error("    ts-node server.ts <IP> <PORT> --config cluster.json");
    console.error("  Mode 3 (Dynamic join):");
    console.error("    ts-node server.ts <IP> <PORT> [CONTACT_IP] [CONTACT_PORT]");
    process.exit(1);
  }

  const myIp = args[0];
  const myPort = parseInt(args[1], 10);
  const myAddress: Address = createAddress(myIp, myPort);
  
  // PRE-DEFINED CLUSTER MEMBERSHIP (hardcoded)
  // Uncomment dan sesuaikan dengan cluster Anda
  const PREDEFINED_CLUSTER = [
    createAddress("127.0.0.1", 5001),
    createAddress("127.0.0.1", 5002),
    createAddress("127.0.0.1", 5003),
  ];
  
  let clusterAddresses: Address[] = [];
  let contactNode: Address | null = null;
  let useStaticMembership = false;  // Flag untuk mode cluster static

  // Mode 1: Use predefined cluster (--cluster flag, hardcoded)
  if (args.length >= 3 && args[2] === "--cluster") {
    // Get all peers from predefined cluster (exclude self)
    clusterAddresses = PREDEFINED_CLUSTER.filter(
      addr => !(addr.ip === myIp && addr.port === myPort)
    );
    
    useStaticMembership = true;  // Static membership mode
    
    console.log(`[CLUSTER] Using predefined cluster with ${PREDEFINED_CLUSTER.length} total nodes`);
    console.log(`[CLUSTER] My peers: ${clusterAddresses.map(addressToString).join(", ")}`);
  }
  // Mode 2: Load from config file (--config <file>)
  else if (args.length >= 4 && args[2] === "--config") {
    const configPath = args[3];
    const fullCluster = loadClusterConfig(configPath);
    
    if (fullCluster.length === 0) {
      console.error(`Failed to load cluster config from ${configPath}`);
      process.exit(1);
    }
    
    // Get all peers (exclude self)
    clusterAddresses = fullCluster.filter(
      addr => !(addr.ip === myIp && addr.port === myPort)
    );
    
    useStaticMembership = true;  // Static membership mode
    
    console.log(`[CONFIG] Loaded cluster config from ${configPath}`);
    console.log(`[CONFIG] Total nodes: ${fullCluster.length}, My peers: ${clusterAddresses.length}`);
  }
  // Mode 3: Dynamic join (original behavior)
  else if (args.length >= 4) {
    const contactIp = args[2];
    const contactPort = parseInt(args[3], 10);
    contactNode = createAddress(contactIp, contactPort);
    clusterAddresses.push(contactNode);
    
    console.log(`[DYNAMIC] Joining cluster via ${addressToString(contactNode)}`);
  }

  // Create KVStore instance
  const store = new KVStore();

  // Create RaftNode dengan KVStore
  const raftNode = new RaftNode(myAddress, clusterAddresses, store);

  const app = express();
  app.use(express.json());

  // POST /requestVote - untuk election
  app.post("/requestVote", (req: Request, res: Response) => {
    const args: RequestVoteArgs = req.body;
    const reply = raftNode.requestVote(args);
    res.json(reply);
  });

  // POST /appendEntries - untuk heartbeat dan log replication
  app.post("/appendEntries", (req: Request, res: Response) => {
    const args: AppendEntriesArgs = req.body;
    const reply = raftNode.appendEntries(args);
    res.json(reply);
  });

  // POST /installSnapshot - untuk snapshot replication
  app.post("/installSnapshot", (req: Request, res: Response) => {
    const args = req.body;
    const reply = raftNode.installSnapshot(args);
    res.json(reply);
  });

  // POST /execute - untuk client command
  app.post("/execute", (req: Request, res: Response) => {
    const args: ClientExecuteArgs = req.body;
    const reply = raftNode.execute(args.command);
    res.json(reply);
  });

  // POST /request_log - untuk get log dari leader
  app.post("/request_log", (req: Request, res: Response) => {
    const reply = raftNode.requestLog();
    res.json(reply);
  });

  // POST /applyMembership - untuk node baru join
  app.post("/applyMembership", (req: Request, res: Response) => {
    const request: ApplyMembershipRequest = req.body;
    const reply = raftNode.applyMembership(request);
    res.json(reply);
  });

  // POST /addMember - untuk add member command
  app.post("/addMember", (req: Request, res: Response) => {
    const { ip, port } = req.body;
    const nodeAddr = createAddress(ip, port);
    const result = raftNode.addMember(nodeAddr);
    res.json(result);
  });

  // POST /removeMember - untuk remove member command
  app.post("/removeMember", (req: Request, res: Response) => {
    const { ip, port } = req.body;
    const nodeAddr = createAddress(ip, port);
    const result = raftNode.removeMember(nodeAddr);
    res.json(result);
  });

  // GET /info - untuk debug cluster info
  app.get("/info", (req: Request, res: Response) => {
    const info = raftNode.getClusterInfo();
    const snapshotInfo = raftNode.getSnapshotInfo();
    res.json({
      ...info,
      snapshot: snapshotInfo,
    });
  });

  async function joinCluster(contact: Address, selfAddr: Address): Promise<void> {
    let target = contact;
    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        const url = `http://${target.ip}:${target.port}/applyMembership`;
        const response = await fetch(url, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ nodeAddr: selfAddr }),
        });

        if (!response.ok) {
          console.error(`[JOIN] HTTP error ${response.status} to ${url}`);
          continue;
        }

        const reply = (await response.json()) as ApplyMembershipResponse;

        if (reply.status === "redirected" && reply.leaderAddr) {
          console.log(
            `[JOIN] Redirected to leader ${addressToString(reply.leaderAddr)}`
          );
          target = reply.leaderAddr;
          continue;
        }

        if (reply.status === "success" && reply.log && reply.clusterAddrList) {
          raftNode.bootstrapFromMembership(reply.log, reply.clusterAddrList);
          console.log(
            `[JOIN] Joined cluster via ${addressToString(
              target
            )}. Cluster size: ${reply.clusterAddrList.length}`
          );
          return;
        }

        console.error(
          `[JOIN] Failed: ${reply.message ?? "unknown error"} (status=${
            reply.status
          })`
        );
        return;
      } catch (err) {
        console.error(`[JOIN] Error contacting ${addressToString(target)}:`, err);
      }
    }
    console.error("[JOIN] Exhausted join attempts");
  }

  // Start Server
  app.listen(myPort, myIp, () => {
    console.log(`\n${'='.repeat(50)}`);
    console.log(`Raft Server started at ${addressToString(myAddress)}`);
    console.log(`${'='.repeat(50)}\n`);

    raftNode.start();

    // Static membership mode (--cluster or --config):
    // All nodes already know the full cluster membership
    // No need to join via applyMembership
    if (useStaticMembership) {
      console.log(`[STATIC] Starting with known cluster membership (${clusterAddresses.length + 1} nodes)\n`);
      // Nodes will discover leader through election/heartbeat
    }
    // Dynamic join mode:
    // Node needs to contact existing cluster to join
    else if (contactNode) {
      console.log(`Joining cluster via ${addressToString(contactNode)}...\n`);
      joinCluster(contactNode, myAddress);
    }
    // Bootstrap mode (first node)
    else {
      console.log(`Starting as initial leader (first node)\n`);
    }
  });

  // Graceful shutdown
  process.on('SIGINT', () => {
    console.log('\n\n Shutting down gracefully...');
    raftNode.shutdown();
    process.exit(0);
  });
}

main();
import express, { Request, Response } from "express";
import { RaftNode } from "./src/raft/RaftNode";
import { KVStore } from "./src/app/KVStore";
import { Address, createAddress, addressToString } from "./src/struct/Address";
import {
  RequestVoteArgs,
  AppendEntriesArgs,
  ClientExecuteArgs,
} from "./src/types/rpc";

/**
 Mengambil argumen dari terminal: IP, Port, dan IP Contact Node (opsional)
 */
function main() {
  const args = process.argv.slice(2);
  if (args.length < 2) {
    console.error(
      "Usage: ts-node src/server.ts <IP> <PORT> [CONTACT_IP] [CONTACT_PORT]"
    );
    process.exit(1);
  }

  const myIp = args[0];
  const myPort = parseInt(args[1], 10);
  const myAddress: Address = createAddress(myIp, myPort);
  const clusterAddresses: Address[] = [myAddress];
  let contactNode: Address | null = null;
  if (args.length >= 4) {
    const contactIp = args[2]; // args[0] = ts-node, args[1] = path
    const contactPort = parseInt(args[3], 10);
    contactNode = createAddress(contactIp, contactPort);
    clusterAddresses.push(contactNode);
  }

  const store = new KVStore();

  // RaftNode belum terhubung dengan KVStore
  const raftNode = new RaftNode(myAddress, clusterAddresses);

  const app = express();
  app.use(express.json());

  // POST /requestVote
  app.post("/requestVote", (req: Request, res: Response) => {
    const args: RequestVoteArgs = req.body;
    const reply = raftNode.requestVote(args);
    res.json(reply);
  });

  // POST /appendEntries
  app.post("/appendEntries", (req: Request, res: Response) => {
    const args: AppendEntriesArgs = req.body;
    const reply = raftNode.appendEntries(args);
    res.json(reply);
  });

  // POST /execute
  app.post("/execute", (req: Request, res: Response) => {
    const args: ClientExecuteArgs = req.body;
    const reply = raftNode.execute(args.command);
    res.json(reply);
  });

  // POST /request_log
  app.post("/request_log", (req: Request, res: Response) => {
    const reply = raftNode.requestLog();
    res.json(reply);
  });

  // Start Server
  app.listen(myPort, myIp, () => {
    console.log(`Server Raft jalan di ${addressToString(myAddress)}`);
    if (contactNode) {
      console.log(`Terhubung ke cluster via ${addressToString(contactNode)}`);
      // TODO: RaftNode join cluster
    }

    raftNode.start();
  });
}

main();

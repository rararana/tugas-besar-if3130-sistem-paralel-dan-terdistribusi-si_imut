import * as readline from "readline";
import { Address, addressToString } from "./src/struct/Address";
import { ClientExecuteReply, RequestLogReply } from "./src/types/rpc";

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
});

function readConsoleInput(): Promise<string> {
  return new Promise((resolve) => {
    rl.question("> ", (answer) => {
      resolve(answer);
    });
  });
}

async function sendExecuteRPC(
  target: Address,
  commandStr: string
): Promise<ClientExecuteReply> {
  const url = `http://${target.ip}:${target.port}/execute`;
  const body = JSON.stringify({ command: commandStr });
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: body,
  });

  if (!response.ok) {
    throw new Error(`HTTP Error: ${response.status}`);
  }

  return (await response.json()) as ClientExecuteReply;
}

async function sendRequestLogRPC(target: Address): Promise<RequestLogReply> {
  const url = `http://${target.ip}:${target.port}/request_log`;
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
  });

  if (!response.ok) {
    throw new Error(`HTTP Error: ${response.status}`);
  }

  return (await response.json()) as RequestLogReply;
}

async function sendAddMemberRPC(
  target: Address,
  nodeIp: string,
  nodePort: number
): Promise<{ success: boolean; message: string }> {
  const url = `http://${target.ip}:${target.port}/addMember`;
  const body = JSON.stringify({ ip: nodeIp, port: nodePort });
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: body,
  });

  if (!response.ok) {
    throw new Error(`HTTP Error: ${response.status}`);
  }

  return await response.json();
}

async function sendRemoveMemberRPC(
  target: Address,
  nodeIp: string,
  nodePort: number
): Promise<{ success: boolean; message: string }> {
  const url = `http://${target.ip}:${target.port}/removeMember`;
  const body = JSON.stringify({ ip: nodeIp, port: nodePort });
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: body,
  });

  if (!response.ok) {
    throw new Error(`HTTP Error: ${response.status}`);
  }

  return await response.json();
}

let currentLeader: Address;

function printHelp() {
  console.log("\nAvailable Commands:");
  console.log("  KVStore Commands:");
  console.log("    PING                    - Test connection");
  console.log("    GET <key>               - Get value");
  console.log("    SET <key> <value>       - Set value");
  console.log("    APPEND <key> <value>    - Append to value");
  console.log("    DEL <key>               - Delete key");
  console.log("    STRLN <key>             - Get value length");
  console.log("\n  Cluster Commands:");
  console.log("    REQUEST_LOG             - Get log from leader");
  console.log("    ADD_MEMBER <ip> <port>  - Add member to cluster");
  console.log("    REMOVE_MEMBER <ip> <port> - Remove member from cluster");
  console.log("\n  Special Commands:");
  console.log("    HELP                    - Show this help");
  console.log("    EXIT                    - Exit client\n");
}

async function handleSpecialCommand(input: string): Promise<boolean> {
  const parts = input.split(" ");
  const cmd = parts[0];

  if (cmd === "HELP") {
    printHelp();
    return true;
  }

  if (cmd === "REQUEST_LOG") {
    try {
      const response = await sendRequestLogRPC(currentLeader);
      if (response.success) {
        console.log(`\nLog Entries (${response.log.length} total):`);
        response.log.forEach((entry, idx) => {
          console.log(
            `  [${idx + 1}] Index=${entry.index}, Term=${entry.term}, Cmd="${
              entry.command
            }"`
          );
        });
        console.log();
      } else if (response.leaderAddress) {
        console.log(
          `\x1b[33m[INFO] Not leader. Leader is ${addressToString(
            response.leaderAddress
          )}\x1b[0m`
        );
        currentLeader = response.leaderAddress;
      }
    } catch (error) {
      console.error(`\x1b[31m[ERROR] Failed to get log\x1b[0m`);
    }
    return true;
  }

  if (cmd === "ADD_MEMBER") {
    if (parts.length !== 3) {
      console.log("\x1b[31mUsage: ADD_MEMBER <ip> <port>\x1b[0m");
      return true;
    }
    try {
      const nodeIp = parts[1];
      const nodePort = parseInt(parts[2], 10);
      const response = await sendAddMemberRPC(currentLeader, nodeIp, nodePort);
      if (response.success) {
        console.log(`\x1b[32m✓ ${response.message}\x1b[0m`);
      } else {
        console.log(`\x1b[31m✗ ${response.message}\x1b[0m`);
      }
    } catch (error) {
      console.error(`\x1b[31m[ERROR] Failed to add member\x1b[0m`);
    }
    return true;
  }

  if (cmd === "REMOVE_MEMBER") {
    if (parts.length !== 3) {
      console.log("\x1b[31mUsage: REMOVE_MEMBER <ip> <port>\x1b[0m");
      return true;
    }
    try {
      const nodeIp = parts[1];
      const nodePort = parseInt(parts[2], 10);
      const response = await sendRemoveMemberRPC(
        currentLeader,
        nodeIp,
        nodePort
      );
      if (response.success) {
        console.log(`\x1b[32m✓ ${response.message}\x1b[0m`);
      } else {
        console.log(`\x1b[31m✗ ${response.message}\x1b[0m`);
      }
    } catch (error) {
      console.error(`\x1b[31m[ERROR] Failed to remove member\x1b[0m`);
    }
    return true;
  }

  return false;
}

async function main() {
  // Parse command line arguments
  const args = process.argv.slice(2);
  if (args.length < 2) {
    console.error("Usage: ts-node client.ts <IP> <PORT>");
    console.error("Example: ts-node client.ts 127.0.0.1 5001");
    process.exit(1);
  }

  const serverIp = args[0];
  const serverPort = parseInt(args[1], 10);

  if (isNaN(serverPort)) {
    console.error("Error: PORT must be a number");
    process.exit(1);
  }

  currentLeader = { ip: serverIp, port: serverPort };

  console.clear();
  console.log("=".repeat(60));
  console.log("RAFT CLIENT STARTED");
  console.log("=".repeat(60));
  console.log(`Connecting to: ${addressToString(currentLeader)}`);
  console.log(`\nType HELP for available commands, or EXIT to quit.\n`);

  while (true) {
    const input = await readConsoleInput();
    const trimmed = input.trim();

    if (trimmed === "EXIT") {
      console.log("\nGoodbye!\n");
      process.exit(0);
    }

    if (trimmed === "") {
      continue;
    }

    // Handle special commands
    const handled = await handleSpecialCommand(trimmed);
    if (handled) {
      continue;
    }

    // Handle KVStore commands
    try {
      const response = await sendExecuteRPC(currentLeader, trimmed);
      if (response.success) {
        console.log(`✓ ${response.result}`);
      } else if (response.leaderAddress) {
        console.log(
          `\x1b[33m[INFO] Redirecting to Leader at ${addressToString(
            response.leaderAddress
          )}...\x1b[0m`
        );
        currentLeader = response.leaderAddress;
        console.log("Retrying request...");
        const retryResponse = await sendExecuteRPC(currentLeader, trimmed);

        if (retryResponse.success) {
          console.log(`✓ ${retryResponse.result}`);
        } else {
          console.log(`\x1b[31m✗ Failed executing on new leader.\x1b[0m`);
        }
      } else {
        console.log(`\x1b[31m✗ Request failed.\x1b[0m`);
      }
    } catch (error) {
      console.error(
        `\x1b[31m[ERROR] Failed connecting to server ${addressToString(
          currentLeader
        )}.\x1b[0m`
      );
    }
  }
}

main();

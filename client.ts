import * as readline from "readline";
import { Address, addressToString } from "./src/struct/Address";
import { ClientExecuteReply } from "./src/types/rpc";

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

async function sendRPC(
  target: Address,
  method: string,
  commandStr: string
): Promise<ClientExecuteReply> {
  const url = `http://${target.ip}:${target.port}/${method}`;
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

let currentLeader: Address = { ip: "127.0.0.1", port: 5001 };

async function main() {
  console.clear();
  console.log("=== RAFT CLIENT STARTED ===");
  console.log(`Current Leader: ${addressToString(currentLeader)}`);
  console.log("Type a command (ping, get, set, append, strln, del). \n");

  while (true) {
    const input = await readConsoleInput();
    if (input.trim().toLowerCase() === "exit") {
      process.exit(0);
    }

    try {
      const response = await sendRPC(currentLeader, "execute", input);
      if (response.success) {
        console.log(`Output: ${response.result}`);
      } else if (response.leaderAddress) {
        console.log(
          `\x1b[33m[INFO] Redirecting to Leader at ${addressToString(
            response.leaderAddress
          )}...\x1b[0m`
        );
        currentLeader = response.leaderAddress;
        console.log("Retrying request...");
        const retryResponse = await sendRPC(currentLeader, "execute", input);

        if (retryResponse.success) {
          console.log(`Output: ${retryResponse.result}`);
        } else {
          console.log(`Error: Failed executing new leader.`);
        }
      } else {
        console.log(`Error: Request failed.`);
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

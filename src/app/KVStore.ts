import { Command, CommandParser } from "./Command";
import { TransactionManager } from "./Transaction";

export class KVStore {
  private data: Map<string, string>;
  private transactionManager: TransactionManager;

  constructor() {
    this.data = new Map<string, string>();
    this.transactionManager = new TransactionManager();
  }

  /**
   * Create a snapshot of the current KV store state
   */
  public snapshot(): Map<string, string> {
    return new Map(this.data);
  }

  /**
   * Restore KV store state from a snapshot
   */
  public restore(snapshot: Map<string, string>): void {
    this.data = new Map(snapshot);
  }

  /**
   * Get the current data (for debugging/inspection)
   */
  public getData(): Map<string, string> {
    return new Map(this.data);
  }

  /**
   Dipanggil RaftNode saat log sudah committed
   */
  public execute(cmd: Command): string | number {
    switch (cmd.operation) {
      case "PING":
        return this.ping();
      case "GET":
        if (cmd.key) return this.get(cmd.key);
        break;
      case "SET":
        if (cmd.key && cmd.value) return this.set(cmd.key, cmd.value);
        break;
      case "STRLN":
        if (cmd.key) return this.strln(cmd.key);
        break;
      case "DEL":
        if (cmd.key) return this.del(cmd.key);
        break;
      case "APPEND":
        if (cmd.key && cmd.value) return this.append(cmd.key, cmd.value);
        break;
      case "TRANSACTION":
        if (cmd.commands && cmd.transactionId) {
          return this.executeTransaction(cmd.commands, cmd.transactionId);
        }
        break;
      default:
        return "Unknown command";
    }
    return "Invalid command";
  }

  private executeTransaction(
    commandStrings: string[],
    transactionId: string
  ): string {
    const commands: Command[] = [];
    for (const cmdStr of commandStrings) {
      const parsed = CommandParser.parse(cmdStr);
      if (typeof parsed === "string") {
        return `Transaction failed: Invalid command '${cmdStr}' - ${parsed}`;
      }

      if (parsed.operation === "TRANSACTION") {
        return "Transaction failed: Nested transactions not allowed";
      }

      commands.push(parsed);
    }

    const beginResult = this.transactionManager.beginTransaction(
      transactionId,
      commands,
      this.data
    );

    if (!beginResult.success) {
      return `Transaction failed: ${beginResult.message}`;
    }

    const results: string[] = [];
    let allSucceeded = true;

    for (let i = 0; i < commands.length; i++) {
      const cmd = commands[i];
      try {
        const result = this.executeCommand(cmd);
        results.push(`[${i + 1}] ${CommandParser.toString(cmd)}: ${result}`);
      } catch (error) {
        allSucceeded = false;
        results.push(
          `[${i + 1}] ${CommandParser.toString(cmd)}: FAILED - ${error}`
        );
        break; // stop on first failure
      }
    }

    if (allSucceeded) {
      const commitResult =
        this.transactionManager.commitTransaction(transactionId);
      if (commitResult.success) {
        return `Transaction ${transactionId} committed successfully:\n${results.join(
          "\n"
        )}`;
      } else {
        return `Transaction commit failed: ${commitResult.message}`;
      }
    } else {
      const rollbackResult = this.transactionManager.rollbackTransaction(
        transactionId,
        this.data
      );
      return `Transaction ${transactionId} rolled back:\n${results.join(
        "\n"
      )}\nRollback: ${rollbackResult.message}`;
    }
  }

  private executeCommand(cmd: Command): string | number {
    switch (cmd.operation) {
      case "PING":
        return this.ping();
      case "GET":
        if (cmd.key) return this.get(cmd.key);
        break;
      case "SET":
        if (cmd.key && cmd.value) return this.set(cmd.key, cmd.value);
        break;
      case "STRLN":
        if (cmd.key) return this.strln(cmd.key);
        break;
      case "DEL":
        if (cmd.key) return this.del(cmd.key);
        break;
      case "APPEND":
        if (cmd.key && cmd.value) return this.append(cmd.key, cmd.value);
        break;
      default:
        throw new Error("Unknown command");
    }
    throw new Error("Invalid command");
  }

  private ping(): string {
    return "PONG";
  }

  private get(key: string): string {
    return this.data.get(key) ?? "Key not found";
  }

  private set(key: string, value: string): string {
    this.data.set(key, value);
    return "OK";
  }

  private append(key: string, value: string): string {
    if (this.data.get(key) == undefined) this.data.set(key, value);
    else {
      const oldvalue = this.data.get(key);
      this.data.set(key, oldvalue + value);
    }
    return "OK";
  }

  private del(key: string): string {
    const oldvalue = this.get(key);
    if (oldvalue != "") this.data.delete(key);
    return oldvalue;
  }

  private strln(key: string): number {
    return this.get(key).length;
  }

  public cleanupTransactions(): void {
    this.transactionManager.cleanupOldTransactions();
  }
}

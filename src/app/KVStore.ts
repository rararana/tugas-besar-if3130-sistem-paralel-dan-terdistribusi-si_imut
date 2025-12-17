import { Command } from "./Command";

export class KVStore {
  private data: Map<string, string>;

  constructor() {
    this.data = new Map<string, string>();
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
      default:
        return "Unknown command";
    }
    return "Invalid command";
  }

  private ping(): string {
    return "PONG";
  }

  private get(key: string): string {
    return this.data.get(key) ?? "";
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
}

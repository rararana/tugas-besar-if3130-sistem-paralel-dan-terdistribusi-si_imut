export interface Command {
  operation: "PING" | "GET" | "SET" | "APPEND" | "DEL" | "STRLN" | "TRANSACTION";
  key?: string;
  value?: string;
  commands?: string[];
  transactionId?: string;
}

export class CommandParser {
  // Ubah string ke object Command
  public static parse(input: string): Command | string {
    let words = input.split(" ");

    if (words[0] == "PING") {
      if (words.length != 1) return "Invalid command";
      return {
        operation: "PING",
      };
    } else if (words[0] == "GET" || words[0] == "DEL" || words[0] == "STRLN") {
      if (words.length != 2) return "Invalid command";
      return {
        operation: words[0],
        key: words[1],
      };
    } else if (words[0] == "SET" || words[0] == "APPEND") {
      if (words.length != 3) return "Invalid command";
      return {
        operation: words[0],
        key: words[1],
        value: words[2],
      };
    } else if (words[0] == "TRANSACTION") {
      const commandsStr = input.substring(12).trim();

      if (commandsStr === "") {
        return "Transaction must contain at least one command";
      }

      const commands = commandsStr.split("|").map((cmd) => cmd.trim());

      if (commands.length === 0) {
        return "Transaction must contain at least one command";
      }

      const transactionId = `txn_${Date.now()}_${Math.random().toString(36).substring(7)}`;
      return {
        operation: "TRANSACTION",
        commands: commands,
        transactionId: transactionId,
      };
    }
    return "Invalid command";
  }

  // Ubah object Command ke string
  public static toString(cmd: Command): string {
    if (cmd.operation == "TRANSACTION") {
      return `transaction ${cmd.transactionId} [${cmd.commands?.length || 0} commands]`;
    }
    let str = cmd.operation.toLowerCase();
    if (cmd.key) {
      str += " " + cmd.key;
      if (cmd.value) str += " " + cmd.value;
    }
    return str;
  }
}

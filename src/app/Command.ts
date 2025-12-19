export interface Command {
  operation: "PING" | "GET" | "SET" | "APPEND" | "DEL" | "STRLN";
  key?: string;
  value?: string;
}

export class CommandParser {
  // Ubah string ke object Command
  public static parse(input: string): Command | string {
    let words = input.split(" ");

    const op = words[0].toUpperCase();

    if (op == "PING") {
      if (words.length != 1) return "Invalid command";
      return {
        operation: "PING",
      };
    } else if (op == "GET" || op == "DEL" || op == "STRLN") {
      if (words.length != 2) return "Invalid command";
      return {
        operation: op,
        key: words[1],
      };
    } else if (op == "SET" || op == "APPEND") {
      if (words.length != 3) return "Invalid command";
      return {
        operation: op,
        key: words[1],
        value: words[2],
      };
    }

    return "Invalid command";
  }

  // Ubah object Command ke string
  public static toString(cmd: Command): string {
    let str = cmd.operation.toLowerCase();
    if (cmd.key) {
      str += " " + cmd.key;
      if (cmd.value) str += " " + cmd.value;
    }
    return str;
  }
}

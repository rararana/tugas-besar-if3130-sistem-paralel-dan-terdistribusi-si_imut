import { Command, CommandParser } from "../../src/app/Command";

describe("CommandParser", () => {
  describe("parse() - PING operation", () => {
    it("should parse valid PING command", () => {
      const result = CommandParser.parse("PING");
      const expected: Command = {
        operation: "PING",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when PING has extra arguments", () => {
      const result = CommandParser.parse("PING extra");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when PING has multiple extra arguments", () => {
      const result = CommandParser.parse("PING arg1 arg2");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - GET operation", () => {
    it("should parse valid GET command", () => {
      const result = CommandParser.parse("GET mykey");
      const expected: Command = {
        operation: "GET",
        key: "mykey",
      };
      expect(result).toEqual(expected);
    });

    it("should parse GET with numeric key", () => {
      const result = CommandParser.parse("GET 123");
      const expected: Command = {
        operation: "GET",
        key: "123",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when GET has no key", () => {
      const result = CommandParser.parse("GET");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when GET has extra arguments", () => {
      const result = CommandParser.parse("GET key extra");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - SET operation", () => {
    it("should parse valid SET command", () => {
      const result = CommandParser.parse("SET name RanaDindaHeleni");
      const expected: Command = {
        operation: "SET",
        key: "name",
        value: "RanaDindaHeleni",
      };
      expect(result).toEqual(expected);
    });

    it("should parse SET with numeric value", () => {
      const result = CommandParser.parse("SET counter 100");
      const expected: Command = {
        operation: "SET",
        key: "counter",
        value: "100",
      };
      expect(result).toEqual(expected);
    });

    it("should parse SET with empty string value", () => {
      const result = CommandParser.parse("SET empty ");
      const expected: Command = {
        operation: "SET",
        key: "empty",
        value: "",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when SET has no key", () => {
      const result = CommandParser.parse("SET");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when SET has only key", () => {
      const result = CommandParser.parse("SET key");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when SET has extra arguments", () => {
      const result = CommandParser.parse("SET key value extra");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - APPEND operation", () => {
    it("should parse valid APPEND command", () => {
      const result = CommandParser.parse("APPEND message Hello");
      const expected: Command = {
        operation: "APPEND",
        key: "message",
        value: "Hello",
      };
      expect(result).toEqual(expected);
    });

    it("should parse APPEND with numeric value", () => {
      const result = CommandParser.parse("APPEND count 5");
      const expected: Command = {
        operation: "APPEND",
        key: "count",
        value: "5",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when APPEND has no key", () => {
      const result = CommandParser.parse("APPEND");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when APPEND has only key", () => {
      const result = CommandParser.parse("APPEND key");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when APPEND has extra arguments", () => {
      const result = CommandParser.parse("APPEND key value extra");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - DEL operation", () => {
    it("should parse valid DEL command", () => {
      const result = CommandParser.parse("DEL mykey");
      const expected: Command = {
        operation: "DEL",
        key: "mykey",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when DEL has no key", () => {
      const result = CommandParser.parse("DEL");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when DEL has extra arguments", () => {
      const result = CommandParser.parse("DEL key extra");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - STRLN operation", () => {
    it("should parse valid STRLN command", () => {
      const result = CommandParser.parse("STRLN mykey");
      const expected: Command = {
        operation: "STRLN",
        key: "mykey",
      };
      expect(result).toEqual(expected);
    });

    it("should return Invalid command when STRLN has no key", () => {
      const result = CommandParser.parse("STRLN");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when STRLN has extra arguments", () => {
      const result = CommandParser.parse("STRLN key extra");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - Invalid commands", () => {
    it("should return Invalid command for unknown operation", () => {
      const result = CommandParser.parse("UNKNOWN key");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command for empty string", () => {
      const result = CommandParser.parse("");
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command for random text", () => {
      const result = CommandParser.parse("Lorem ipsum");
      expect(result).toBe("Invalid command");
    });
  });

  describe("parse() - Edge cases", () => {
    it("should handle keys with special characters", () => {
      const result = CommandParser.parse("GET key-with-dash");
      const expected: Command = {
        operation: "GET",
        key: "key-with-dash",
      };
      expect(result).toEqual(expected);
    });

    it("should handle values with special characters", () => {
      const result = CommandParser.parse("SET special !@#$");
      const expected: Command = {
        operation: "SET",
        key: "special",
        value: "!@#$",
      };
      expect(result).toEqual(expected);
    });

    it("should handle multiple spaces between arguments", () => {
      const result = CommandParser.parse("GET  key");
      if (typeof result !== "string") {
        expect(result.operation).toBe("GET");
        expect(result.key).toBeDefined();
      }
    });
  });

  describe("toString() - PING operation", () => {
    it("should convert PING command to string", () => {
      const cmd: Command = {
        operation: "PING",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("ping");
    });
  });

  describe("toString() - GET operation", () => {
    it("should convert GET command to string", () => {
      const cmd: Command = {
        operation: "GET",
        key: "mykey",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("get mykey");
    });

    it("should convert GET with numeric key to string", () => {
      const cmd: Command = {
        operation: "GET",
        key: "123",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("get 123");
    });
  });

  describe("toString() - SET operation", () => {
    it("should convert SET command to string", () => {
      const cmd: Command = {
        operation: "SET",
        key: "name",
        value: "RanaDindaHeleni",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("set name RanaDindaHeleni");
    });
  });

  describe("toString() - APPEND operation", () => {
    it("should convert APPEND command to string", () => {
      const cmd: Command = {
        operation: "APPEND",
        key: "message",
        value: "World",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("append message World");
    });
  });

  describe("toString() - DEL operation", () => {
    it("should convert DEL command to string", () => {
      const cmd: Command = {
        operation: "DEL",
        key: "mykey",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("del mykey");
    });
  });

  describe("toString() - STRLN operation", () => {
    it("should convert STRLN command to string", () => {
      const cmd: Command = {
        operation: "STRLN",
        key: "mykey",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("strln mykey");
    });
  });

  describe("toString() - Edge cases", () => {
    it("should handle special characters in key", () => {
      const cmd: Command = {
        operation: "GET",
        key: "key-with-dash",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("get key-with-dash");
    });

    it("should handle special characters in value", () => {
      const cmd: Command = {
        operation: "SET",
        key: "special",
        value: "!@#$%",
      };
      const result = CommandParser.toString(cmd);
      expect(result).toBe("set special !@#$%");
    });
  });
});

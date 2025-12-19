import { KVStore } from "../../src/app/KVStore";
import { Command } from "../../src/app/Command";

describe("KVStore", () => {
  let store: KVStore;

  beforeEach(() => {
    store = new KVStore();
  });

  describe("PING operation", () => {
    it("should return PONG", () => {
      const cmd: Command = { operation: "PING" };
      const result = store.execute(cmd);
      expect(result).toBe("PONG");
    });
  });

  describe("SET operation", () => {
    it("should set a new key-value pair", () => {
      const cmd: Command = {
        operation: "SET",
        key: "name",
        value: "RanaDindaHeleni",
      };
      const result = store.execute(cmd);
      expect(result).toBe("OK");
    });

    it("should overwrite existing value", () => {
      const setCmd1: Command = {
        operation: "SET",
        key: "counter",
        value: "10",
      };
      const setCmd2: Command = {
        operation: "SET",
        key: "counter",
        value: "20",
      };

      store.execute(setCmd1);
      const result = store.execute(setCmd2);
      expect(result).toBe("OK");
      const getCmd: Command = {
        operation: "GET",
        key: "counter",
      };
      expect(store.execute(getCmd)).toBe("20");
    });

    it("should return Invalid command when key is missing", () => {
      const cmd: Command = {
        operation: "SET",
        key: undefined,
        value: "test",
      };
      const result = store.execute(cmd);
      expect(result).toBe("Invalid command");
    });

    it("should return Invalid command when value is missing", () => {
      const cmd: Command = {
        operation: "SET",
        key: "test",
        value: undefined,
      };
      const result = store.execute(cmd);
      expect(result).toBe("Invalid command");
    });
  });

  describe("GET operation", () => {
    it("should get existing value", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "user",
        value: "Bob",
      };
      store.execute(setCmd);

      const getCmd: Command = {
        operation: "GET",
        key: "user",
      };
      const result = store.execute(getCmd);

      expect(result).toBe("Bob");
    });

    it("should return empty string for non-existent key", () => {
      const cmd: Command = {
        operation: "GET",
        key: "nonexistent",
      };
      const result = store.execute(cmd);
      expect(result).toBe("");
    });

    it("should return Invalid command when key is missing", () => {
      const cmd: Command = {
        operation: "GET",
        key: undefined,
      };
      const result = store.execute(cmd);
      expect(result).toBe("Invalid command");
    });
  });

  describe("APPEND operation", () => {
    it("should append to existing value", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "message",
        value: "Hello",
      };
      store.execute(setCmd);

      const appendCmd: Command = {
        operation: "APPEND",
        key: "message",
        value: " World",
      };
      const result = store.execute(appendCmd);
      expect(result).toBe("OK");

      const getCmd: Command = {
        operation: "GET",
        key: "message",
      };
      expect(store.execute(getCmd)).toBe("Hello World");
    });

    it("should create new key if it does not exist", () => {
      const appendCmd: Command = {
        operation: "APPEND",
        key: "newkey",
        value: "FirstValue",
      };
      const result = store.execute(appendCmd);
      expect(result).toBe("OK");

      const getCmd: Command = {
        operation: "GET",
        key: "newkey",
      };
      expect(store.execute(getCmd)).toBe("FirstValue");
    });

    it("should append multiple times correctly", () => {
      const append1: Command = {
        operation: "APPEND",
        key: "text",
        value: "A",
      };
      const append2: Command = {
        operation: "APPEND",
        key: "text",
        value: "B",
      };
      const append3: Command = {
        operation: "APPEND",
        key: "text",
        value: "C",
      };

      store.execute(append1);
      store.execute(append2);
      store.execute(append3);

      const getCmd: Command = {
        operation: "GET",
        key: "text",
      };
      expect(store.execute(getCmd)).toBe("ABC");
    });

    it("should return Invalid command when key or value is missing", () => {
      const cmd1: Command = {
        operation: "APPEND",
        key: undefined,
        value: "test",
      };
      expect(store.execute(cmd1)).toBe("Invalid command");

      const cmd2: Command = {
        operation: "APPEND",
        key: "test",
        value: undefined,
      };
      expect(store.execute(cmd2)).toBe("Invalid command");
    });
  });

  describe("DEL operation", () => {
    it("should delete existing key and return its value", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "toDelete",
        value: "DeleteMe",
      };
      store.execute(setCmd);

      const delCmd: Command = {
        operation: "DEL",
        key: "toDelete",
      };
      const result = store.execute(delCmd);
      expect(result).toBe("DeleteMe");

      const getCmd: Command = {
        operation: "GET",
        key: "toDelete",
      };
      expect(store.execute(getCmd)).toBe("");
    });

    it("should return empty string when deleting non-existent key", () => {
      const delCmd: Command = {
        operation: "DEL",
        key: "notExist",
      };
      const result = store.execute(delCmd);
      expect(result).toBe("");
    });

    it("should return Invalid command when key is missing", () => {
      const cmd: Command = {
        operation: "DEL",
        key: undefined,
      };
      const result = store.execute(cmd);
      expect(result).toBe("Invalid command");
    });
  });

  describe("STRLN operation", () => {
    it("should return length of existing value", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "word",
        value: "Hello",
      };
      store.execute(setCmd);

      const strlnCmd: Command = {
        operation: "STRLN",
        key: "word",
      };
      const result = store.execute(strlnCmd);

      expect(result).toBe(5);
    });

    it("should return 0 for non-existent key", () => {
      const strlnCmd: Command = {
        operation: "STRLN",
        key: "notExist",
      };
      const result = store.execute(strlnCmd);
      expect(result).toBe(0);
    });

    it("should return 0 for empty string value", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "empty",
        value: "",
      };
      store.execute(setCmd);

      const strlnCmd: Command = {
        operation: "STRLN",
        key: "empty",
      };
      const result = store.execute(strlnCmd);

      expect(result).toBe(0);
    });

    it("should return Invalid command when key is missing", () => {
      const cmd: Command = {
        operation: "STRLN",
        key: undefined,
      };
      const result = store.execute(cmd);
      expect(result).toBe("Invalid command");
    });
  });

  describe("Complex scenarios", () => {
    it("should handle SET -> APPEND -> GET -> STRLN -> DEL workflow", () => {
      const set1: Command = {
        operation: "SET",
        key: "kunci",
        value: "satu",
      };
      expect(store.execute(set1)).toBe("OK");

      const append1: Command = {
        operation: "APPEND",
        key: "kunci",
        value: "dua",
      };
      expect(store.execute(append1)).toBe("OK");

      const get1: Command = {
        operation: "GET",
        key: "kunci",
      };
      expect(store.execute(get1)).toBe("satudua");

      const strln1: Command = {
        operation: "STRLN",
        key: "kunci",
      };
      expect(store.execute(strln1)).toBe(7);

      const del1: Command = {
        operation: "DEL",
        key: "kunci",
      };
      expect(store.execute(del1)).toBe("satudua");

      const get2: Command = {
        operation: "GET",
        key: "kunci",
      };
      expect(store.execute(get2)).toBe("");
    });
  });

  describe("Edge cases", () => {
    it("should handle special characters in values", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "special",
        value: "!@#$%^&*()",
      };
      store.execute(setCmd);

      const getCmd: Command = {
        operation: "GET",
        key: "special",
      };
      expect(store.execute(getCmd)).toBe("!@#$%^&*()");
    });

    it("should handle numeric strings", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "number",
        value: "12345",
      };
      store.execute(setCmd);

      const getCmd: Command = {
        operation: "GET",
        key: "number",
      };
      expect(store.execute(getCmd)).toBe("12345");
    });

    it("should handle empty string values", () => {
      const setCmd: Command = {
        operation: "SET",
        key: "empty",
        value: "",
      };
      store.execute(setCmd);

      const getCmd: Command = {
        operation: "GET",
        key: "empty",
      };
      expect(store.execute(getCmd)).toBe("");
    });

    it("should handle multiple operations on same key", () => {
      store.execute({ operation: "SET", key: "test", value: "A" });
      store.execute({ operation: "APPEND", key: "test", value: "B" });
      store.execute({ operation: "SET", key: "test", value: "C" });
      store.execute({ operation: "APPEND", key: "test", value: "D" });

      expect(store.execute({ operation: "GET", key: "test" })).toBe("CD");
    });
  });

  describe("Invalid operations", () => {
    it("should return Unknown command for invalid operation", () => {
      const cmd = {
        operation: "INVALID" as any,
        key: "test",
      };
      const result = store.execute(cmd);
      expect(result).toBe("Unknown command");
    });
  });
});

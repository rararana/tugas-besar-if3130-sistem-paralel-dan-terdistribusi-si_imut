import { Command } from "../app/Command";
import { randomUUID } from "crypto";

export interface TransactionCommand {
    operation: "BEGIN" | "EXEC" | "COMMIT" | "ROLLBACK";
    transactionId?: string;
    commands?: string[]; // array of command strings
}

export interface TransactionState {
    id: string;
    commands: Command[];
    originalState: Map<string, string>; //backup affected keys
    affectedKeys: Set<string>;
    status: "PENDING" | "COMMITTED" | "ROLLED_BACK";
    timestamp: number;
}

export class TransactionManager {
    private activeTransactions: Map<string, TransactionState>;
    private transactionLocks: Map<string, string>; // key: transactionId

    constructor() {
        this.activeTransactions = new Map();
        this.transactionLocks = new Map();
    }

    public static parseTransaction(input: string): TransactionCommand | string {
        const trimmed = input.trim();

        if (!trimmed.startsWith("TRANSACTION ")) {
            return "Invalid transaction command";
        }

        // remove "TRANSACTION " prefix
        const commandsStr = trimmed.substring(12).trim();

        if (commandsStr === "") {
            return "Transaction must contain at least one command";
        }

        // Split by |
        const commands = commandsStr.split("|").map((cmd) => cmd.trim());

        if (commands.length === 0) {
            return "Transaction must contain at least one command";
        }

        return {
            operation: "EXEC",
            transactionId: this.generateTransactionId(),
            commands: commands,
        };
    }

    private static generateTransactionId(): string {
        return `txn_${randomUUID()}`;
    }

    public isKeyLocked(key: string, transactionId: string): boolean {
        const lockingTxn = this.transactionLocks.get(key);
        return lockingTxn !== undefined && lockingTxn !== transactionId;
    }

    public acquireLocks(
        transactionId: string,
        keys: string[]
    ): { success: boolean; message: string } {
        for (const key of keys) {
            if (this.isKeyLocked(key, transactionId)) {
                return {
                    success: false,
                    message: `Key '${key}' is locked by another transaction`,
                };
            }
        }

        for (const key of keys) {
            this.transactionLocks.set(key, transactionId);
        }

        return { success: true, message: "Locks acquired" };
    }

    public releaseLocks(transactionId: string): void {
        const keysToRelease: string[] = [];

        for (const [key, txnId] of this.transactionLocks.entries()) {
            if (txnId === transactionId) {
                keysToRelease.push(key);
            }
        }

        for (const key of keysToRelease) {
            this.transactionLocks.delete(key);
        }
    }

    //For rollback
    public createBackup(
        dataStore: Map<string, string>,
        keys: string[]
    ): Map<string, string> {
        const backup = new Map<string, string>();

        for (const key of keys) {
            const value = dataStore.get(key);
            if (value !== undefined) {
                backup.set(key, value);
            }
        }

        return backup;
    }

    public extractAffectedKeys(commands: Command[]): string[] {
        const keys = new Set<string>();

        for (const cmd of commands) {
            if (cmd.key) {
                keys.add(cmd.key);
            }
        }

        return Array.from(keys);
    }

    public beginTransaction(
        transactionId: string,
        commands: Command[],
        dataStore: Map<string, string>
    ): { success: boolean; message: string; state?: TransactionState } {
        // check if transaction already exists
        if (this.activeTransactions.has(transactionId)) {
            return {
                success: false,
                message: "Transaction already exists",
            };
        }

        const affectedKeys = this.extractAffectedKeys(commands);

        const lockResult = this.acquireLocks(transactionId, affectedKeys);
        if (!lockResult.success) {
            return lockResult;
        }

        const backup = this.createBackup(dataStore, affectedKeys);

        const txnState: TransactionState = {
            id: transactionId,
            commands: commands,
            originalState: backup,
            affectedKeys: new Set(affectedKeys),
            status: "PENDING",
            timestamp: Date.now(),
        };

        this.activeTransactions.set(transactionId, txnState);

        return {
            success: true,
            message: "Transaction started",
            state: txnState,
        };
    }

    public commitTransaction(
        transactionId: string
    ): { success: boolean; message: string } {
        const txnState = this.activeTransactions.get(transactionId);

        if (!txnState) {
            return {
                success: false,
                message: "Transaction not found",
            };
        }

        if (txnState.status !== "PENDING") {
            return {
                success: false,
                message: `Transaction already ${txnState.status}`,
            };
        }

        txnState.status = "COMMITTED";

        this.releaseLocks(transactionId);

        this.activeTransactions.delete(transactionId);

        return {
            success: true,
            message: "Transaction committed successfully",
        };
    }

    public rollbackTransaction(
        transactionId: string,
        dataStore: Map<string, string>
    ): { success: boolean; message: string } {
        const txnState = this.activeTransactions.get(transactionId);

        if (!txnState) {
            return {
                success: false,
                message: "Transaction not found",
            };
        }

        if (txnState.status !== "PENDING") {
            return {
                success: false,
                message: `Transaction already ${txnState.status}`,
            };
        }

        for (const key of txnState.affectedKeys) {
            const originalValue = txnState.originalState.get(key);

            if (originalValue !== undefined) {
                // Key existed before, restore it
                dataStore.set(key, originalValue);
            } else {
                // Key didn't exist before, delete it
                dataStore.delete(key);
            }
        }

        txnState.status = "ROLLED_BACK";

        this.releaseLocks(transactionId);

        this.activeTransactions.delete(transactionId);

        return {
            success: true,
            message: "Transaction rolled back successfully",
        };
    }


    public getTransaction(transactionId: string): TransactionState | undefined {
        return this.activeTransactions.get(transactionId);
    }

    public cleanupOldTransactions(maxAgeMs: number = 60000): void {
        const now = Date.now();

        for (const [txnId, txnState] of this.activeTransactions.entries()) {
            if (now - txnState.timestamp > maxAgeMs) {
                this.releaseLocks(txnId);
                this.activeTransactions.delete(txnId);
            }
        }
    }
}
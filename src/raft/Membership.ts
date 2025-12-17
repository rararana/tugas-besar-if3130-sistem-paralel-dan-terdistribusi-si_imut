import { LogEntry } from "./LogEntry";
import { Address } from "../struct/Address";

export interface ApplyMembershipRequest {
    nodeAddr: Address;
}

export interface ApplyMembershipResponse {
    status: 'success' | 'redirected' | 'failed';
    leaderAddr?: Address | null;
    log?: LogEntry[]; // all the log entries
    clusterAddrList?: Address[];// all the node at cluster (the system)
    message?: string; // if needed (failed)
}

export class MembershipManager {
    // run by node that receive the request to join
    handleApplyMembership(
        request: ApplyMembershipRequest,
        // param from the receiver
        isLeader: boolean,
        leaderAddr: Address | null,
        log: LogEntry[] = [],
        clusterAddrList: Address[] = []
    ): ApplyMembershipResponse {
        if (!isLeader) { // redirect
            if (!leaderAddr) {
                return {
                    status: 'failed',
                    message: 'no leader available'
                };
            }

            return {
                status: "redirected",
                leaderAddr
            };
        }

        // Check if node already exists
        const nodeExists = clusterAddrList.some(addr => addr.ip === request.nodeAddr.ip && addr.port === request.nodeAddr.port);
        
        let newClusterList: Address[];
        
        if (nodeExists) {
            // Node is rejoining - allow it and send current state
            console.log(`[MEMBERSHIP] Node ${request.nodeAddr.ip}:${request.nodeAddr.port} is rejoining cluster`);
            newClusterList = clusterAddrList;  // Keep existing cluster list
        } else {
            // New node joining
            console.log(`[MEMBERSHIP] New node ${request.nodeAddr.ip}:${request.nodeAddr.port} joining cluster`);
            newClusterList = [...clusterAddrList, request.nodeAddr];
        }

        // Send full log and cluster list to (re)joining node 
        return {
            status: 'success',
            leaderAddr,
            log: [...log],
            clusterAddrList: newClusterList
        };
    }

    addMember(nodeAddr: Address, clusterAddrList: Address[]): { success: boolean, clusterList: Address[], message: string } {
        // Check if exist
        const nodeExists = clusterAddrList.some(addr => addr.ip === nodeAddr.ip && addr.port === nodeAddr.port);
        if (nodeExists) {
            return {
                success: false,
                clusterList: clusterAddrList,
                message: 'Node already in cluster'
            };
        }

        const newClusterList = [...clusterAddrList, nodeAddr];

        return {
            success: true,
            clusterList: newClusterList,
            message: `Node ${nodeAddr.ip}:${nodeAddr.port} added`
        };
    }

    removeMember(nodeAddr: Address, clusterAddrList: Address[]): { success: boolean, clusterList: Address[], message: string } {
        const nodeIndex = clusterAddrList.findIndex(addr => addr.ip === nodeAddr.ip && addr.port === nodeAddr.port);
        if (nodeIndex === -1) {
            return {
                success: false,
                clusterList: clusterAddrList,
                message: 'Node not found in cluster'
            };
        }
        const newClusterList = clusterAddrList.filter((_, idx) => idx !== nodeIndex); //remove the match index

        return {
            success: true,
            clusterList: newClusterList,
            message: `Node ${nodeAddr.ip}:${nodeAddr.port} removed`
        };
    }

    //sync log to new node, return entry that need to send
    getInitialSyncEntries(log: LogEntry[], startIndex: number = 0): LogEntry[] {
        if (startIndex >= log.length) {
            return [];
        }
        return log.slice(startIndex);//start from startIndex
    }
}
export interface Address {
    ip: string;
    port: number;
}

export function createAddress(ip: string, port: number): Address {
    return { ip, port };
}

// for display (Address->Str)
export function addressToString(addr: Address): string {
    return `${addr.ip}:${addr.port}`;
}

// (Str -> Address)
export function parseAddress(addrStr: string): Address | null {
    const parts = addrStr.split(`:`);
    if (parts.length !== 2) {
        return null;
    }
    const port = parseInt(parts[1], 10); // as desimal
    if (isNaN(port) || port <= 0 || port > 65535) {
        return null;
    }
    return { ip: parts[0], port };
}

export function addressEquals(addr1: Address, addr2: Address): boolean {
    return addr1.ip === addr2.ip && addr1.port === addr2.port;
}

export function isValidAddress(addr: Address): boolean {
    return (
        addr.ip !== '' &&
        typeof addr.port === 'number' &&
        addr.port > 0 &&
        addr.port <= 65535
    );
}
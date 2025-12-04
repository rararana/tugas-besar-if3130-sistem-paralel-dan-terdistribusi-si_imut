export type TimerCallback = () => void;

export interface TimerHandle {
    clear: () => void;
}

export function createElectionTimer(
    callback: TimerCallback,
    minTimeout: number,
    maxTimeout: number
): TimerHandle {
    const timeout = getRandomTimeout(minTimeout, maxTimeout);
    const timerId = setTimeout(callback, timeout);

    return {
        clear: () => clearTimeout(timerId)
    };
}

export function createHeartbeatTimer(
    callback: TimerCallback,
    interval: number
): TimerHandle {
    const timerId = setInterval(callback, interval);

    return {
        clear: () => clearInterval(timerId)
    };
}

export function getRandomTimeout(min: number, max: number): number {
    return Math.floor(Math.random() * (max - min + 1)) + min;
}

export function delay(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
}

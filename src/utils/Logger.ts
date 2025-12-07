function timestamp(): string {
  const now = new Date();
  return now.toLocaleTimeString("en-US", { hour12: false });
}

export class Logger {
  // INFO LOG
  static info(message: string) {
    console.log(`[INFO] [${timestamp()}] ${message}`);
  }

  // ERROR LOG
  static error(message: string) {
    console.error(`\x1b[31m[ERROR] [${timestamp()}] ${message}\x1b[0m`);
  }

  // DEBUG LOG
  static debug(message: string) {
    if (process.env.DEBUG) {
      console.log(`[DEBUG] ${message}`);
    }
  }
}

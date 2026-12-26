export const DEFAULT_HOST = "0.0.0.0";
export const DEFAULT_PORT = 8082;

export interface Config {
  readonly host: string;
  readonly port: number;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): Config {
  const host = env.HOST === undefined ? DEFAULT_HOST : env.HOST.trim();
  if (host.length === 0) {
    throw new Error("Invalid HOST value: must not be empty");
  }

  let port = DEFAULT_PORT;
  if (env.PORT !== undefined) {
    const rawPort = env.PORT.trim();
    if (!/^\d+$/.test(rawPort)) {
      throw new Error(`Invalid PORT value '${env.PORT}': must be an integer between 1 and 65535`);
    }
    port = Number(rawPort);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      throw new Error(`Invalid PORT value '${env.PORT}': must be between 1 and 65535`);
    }
  }

  return { host, port };
}

export type LogLevel = "debug" | "info" | "warn" | "error";

const ORDER: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 };

export interface Logger {
  debug(msg: string, fields?: Record<string, unknown>): void;
  info(msg: string, fields?: Record<string, unknown>): void;
  warn(msg: string, fields?: Record<string, unknown>): void;
  error(msg: string, fields?: Record<string, unknown>): void;
  /** New logger that adds `fields` (e.g. correlationId) to every line. */
  child(fields: Record<string, unknown>): Logger;
}

export type LogSink = (line: string) => void;

const stdout: LogSink = (line) => process.stdout.write(line + "\n");

/** Serialises errors so they survive JSON.stringify. */
export function errorFields(err: unknown): Record<string, unknown> {
  if (err instanceof Error) {
    return { errorName: err.name, errorMessage: err.message, errorStack: err.stack };
  }
  return { errorMessage: String(err) };
}

/** One JSON object per line: trivially queryable with CloudWatch Logs Insights. */
export function createLogger(
  base: Record<string, unknown> = {},
  opts: { level?: LogLevel; sink?: LogSink; now?: () => Date } = {},
): Logger {
  const min = ORDER[opts.level ?? "info"];
  const sink = opts.sink ?? stdout;
  const now = opts.now ?? (() => new Date());

  const emit = (level: LogLevel, msg: string, fields?: Record<string, unknown>): void => {
    if (ORDER[level] < min) return;
    sink(JSON.stringify({ level, timestamp: now().toISOString(), message: msg, ...base, ...fields }));
  };

  return {
    debug: (m, f) => emit("debug", m, f),
    info: (m, f) => emit("info", m, f),
    warn: (m, f) => emit("warn", m, f),
    error: (m, f) => emit("error", m, f),
    child: (fields) => createLogger({ ...base, ...fields }, { level: opts.level ?? "info", sink, now }),
  };
}

export function levelFromEnv(value: string | undefined): LogLevel {
  return value === "debug" || value === "warn" || value === "error" ? value : "info";
}

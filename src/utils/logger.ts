import winston from 'winston';

const LOG_LEVEL = process.env.LOG_LEVEL || 'info';
const LOG_FORMAT = process.env.LOG_FORMAT || 'json';

const formats = {
  json: winston.format.combine(
    winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss.SSS' }),
    winston.format.errors({ stack: true }),
    winston.format.json(),
  ),
  pretty: winston.format.combine(
    winston.format.timestamp({ format: 'HH:mm:ss.SSS' }),
    winston.format.colorize(),
    winston.format.errors({ stack: true }),
    winston.format.printf(({ timestamp, level, message, component, ...meta }) => {
      const comp = component ? `[${component}]` : '';
      const metaStr = Object.keys(meta).length > 0 ? ` ${JSON.stringify(meta)}` : '';
      return `${timestamp} ${level} ${comp} ${message}${metaStr}`;
    }),
  ),
};

const baseLogger = winston.createLogger({
  level: LOG_LEVEL,
  format: formats[LOG_FORMAT as keyof typeof formats] || formats.json,
  transports: [new winston.transports.Console()],
  defaultMeta: { service: 'hyperflow' },
});

export function createLogger(component: string): winston.Logger {
  return baseLogger.child({ component });
}

export function createTimedLogger(component: string) {
  const logger = createLogger(component);

  return {
    ...logger,
    timed: <T>(operation: string, fn: () => T | Promise<T>): Promise<T> => {
      const start = performance.now();
      const result = fn();

      if (result instanceof Promise) {
        return result.then(
          (value) => {
            logger.debug(`${operation} completed`, {
              durationMs: (performance.now() - start).toFixed(2),
            });
            return value;
          },
          (error) => {
            logger.error(`${operation} failed`, {
              durationMs: (performance.now() - start).toFixed(2),
              error: error.message,
            });
            throw error;
          },
        );
      }

      logger.debug(`${operation} completed`, {
        durationMs: (performance.now() - start).toFixed(2),
      });
      return Promise.resolve(result);
    },
  };
}
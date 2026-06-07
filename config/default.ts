import { z } from 'zod';
import dotenv from 'dotenv';

dotenv.config();

const ConfigSchema = z.object({
  // Node/RPC Configuration
  rpc: z.object({
    primary: z.string().url(),
    fallbacks: z.array(z.string().url()).default([]),
    wsEndpoint: z.string(),
    wsFallbacks: z.array(z.string()).default([]),
    maxRetries: z.number().default(3),
    timeoutMs: z.number().default(5000),
    batchSize: z.number().default(100),
    rateLimitPerSecond: z.number().default(50),
  }),

  // Hyperliquid-specific
  hyperliquid: z.object({
    infoEndpoint: z.string().default('https://api.hyperliquid.xyz/info'),
    exchangeEndpoint: z.string().default('https://api.hyperliquid.xyz/exchange'),
    wsEndpoint: z.string().default('wss://api.hyperliquid.xyz/ws'),
    chainId: z.number().default(999),
  }),

  // Execution Configuration
  execution: z.object({
    maxConcurrentTxns: z.number().default(10),
    maxPendingTxns: z.number().default(50),
    defaultGasMultiplier: z.number().default(1.15),
    maxGasPriceGwei: z.number().default(500),
    confirmationBlocks: z.number().default(1),
    txnTimeoutMs: z.number().default(30000),
    slippageToleranceBps: z.number().default(50), // 0.5%
    retryDelayMs: z.number().default(1000),
    maxRetries: z.number().default(3),
  }),

  // State Management
  state: z.object({
    syncIntervalMs: z.number().default(1000),
    maxBlockLag: z.number().default(5),
    cacheMaxSize: z.number().default(10000),
    cacheTtlMs: z.number().default(60000),
    snapshotIntervalMs: z.number().default(30000),
  }),

  // Database
  database: z.object({
    host: z.string().default('localhost'),
    port: z.number().default(5432),
    name: z.string().default('hyperflow'),
    user: z.string().default('hyperflow'),
    password: z.string(),
    maxConnections: z.number().default(20),
    idleTimeoutMs: z.number().default(30000),
  }),

  // Redis
  redis: z.object({
    host: z.string().default('localhost'),
    port: z.number().default(6379),
    password: z.string().optional(),
    db: z.number().default(0),
    keyPrefix: z.string().default('hf:'),
  }),

  // Kafka
  kafka: z.object({
    brokers: z.array(z.string()).default(['localhost:9092']),
    clientId: z.string().default('hyperflow'),
    groupId: z.string().default('hyperflow-group'),
  }),

  // Metrics
  metrics: z.object({
    enabled: z.boolean().default(true),
    port: z.number().default(9090),
    collectIntervalMs: z.number().default(5000),
  }),

  // Logging
  logging: z.object({
    level: z.enum(['error', 'warn', 'info', 'debug', 'trace']).default('info'),
    format: z.enum(['json', 'pretty']).default('json'),
  }),

  // System
  system: z.object({
    nodeEnv: z.enum(['development', 'staging', 'production']).default('development'),
    shutdownGracePeriodMs: z.number().default(10000),
  }),
});

export type AppConfig = z.infer<typeof ConfigSchema>;

export function loadConfig(): AppConfig {
  const raw = {
    rpc: {
      primary: process.env.RPC_PRIMARY || 'https://rpc.hyperliquid.xyz/evm',
      fallbacks: process.env.RPC_FALLBACKS ? process.env.RPC_FALLBACKS.split(',').filter(Boolean) : [],
      wsEndpoint: process.env.WS_ENDPOINT || '',
      wsFallbacks: process.env.WS_FALLBACKS ? process.env.WS_FALLBACKS.split(',').filter(Boolean) : [],
      maxRetries: parseInt(process.env.RPC_MAX_RETRIES || '3'),
      timeoutMs: parseInt(process.env.RPC_TIMEOUT_MS || '5000'),
      batchSize: parseInt(process.env.RPC_BATCH_SIZE || '100'),
      rateLimitPerSecond: parseInt(process.env.RPC_RATE_LIMIT || '50'),
    },
    hyperliquid: {
      infoEndpoint: process.env.HL_INFO_ENDPOINT || 'https://api.hyperliquid.xyz/info',
      exchangeEndpoint: process.env.HL_EXCHANGE_ENDPOINT || 'https://api.hyperliquid.xyz/exchange',
      wsEndpoint: process.env.HL_WS_ENDPOINT || 'wss://api.hyperliquid.xyz/ws',
      chainId: parseInt(process.env.HL_CHAIN_ID || '999'),
    },
    execution: {
      maxConcurrentTxns: parseInt(process.env.MAX_CONCURRENT_TXNS || '10'),
      maxPendingTxns: parseInt(process.env.MAX_PENDING_TXNS || '50'),
      defaultGasMultiplier: parseFloat(process.env.GAS_MULTIPLIER || '1.15'),
      maxGasPriceGwei: parseInt(process.env.MAX_GAS_PRICE_GWEI || '500'),
      confirmationBlocks: parseInt(process.env.CONFIRMATION_BLOCKS || '1'),
      txnTimeoutMs: parseInt(process.env.TXN_TIMEOUT_MS || '30000'),
      slippageToleranceBps: parseInt(process.env.SLIPPAGE_BPS || '50'),
      retryDelayMs: parseInt(process.env.RETRY_DELAY_MS || '1000'),
      maxRetries: parseInt(process.env.MAX_RETRIES || '3'),
    },
    state: {
      syncIntervalMs: parseInt(process.env.SYNC_INTERVAL_MS || '1000'),
      maxBlockLag: parseInt(process.env.MAX_BLOCK_LAG || '5'),
      cacheMaxSize: parseInt(process.env.CACHE_MAX_SIZE || '10000'),
      cacheTtlMs: parseInt(process.env.CACHE_TTL_MS || '60000'),
      snapshotIntervalMs: parseInt(process.env.SNAPSHOT_INTERVAL_MS || '30000'),
    },
    database: {
      host: process.env.DB_HOST || 'localhost',
      port: parseInt(process.env.DB_PORT || '5432'),
      name: process.env.DB_NAME || 'hyperflow',
      user: process.env.DB_USER || 'hyperflow',
      password: process.env.DB_PASSWORD || 'hyperflow',
      maxConnections: parseInt(process.env.DB_MAX_CONNECTIONS || '20'),
      idleTimeoutMs: parseInt(process.env.DB_IDLE_TIMEOUT_MS || '30000'),
    },
    redis: {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379'),
      password: process.env.REDIS_PASSWORD || undefined,
      db: parseInt(process.env.REDIS_DB || '0'),
      keyPrefix: process.env.REDIS_PREFIX || 'hf:',
    },
    kafka: {
      brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
      clientId: process.env.KAFKA_CLIENT_ID || 'hyperflow',
      groupId: process.env.KAFKA_GROUP_ID || 'hyperflow-group',
    },
    metrics: {
      enabled: process.env.METRICS_ENABLED !== 'false',
      port: parseInt(process.env.METRICS_PORT || '9090'),
      collectIntervalMs: parseInt(process.env.METRICS_INTERVAL_MS || '5000'),
    },
    logging: {
      level: (process.env.LOG_LEVEL || 'info') as any,
      format: (process.env.LOG_FORMAT || 'json') as any,
    },
    system: {
      nodeEnv: (process.env.NODE_ENV || 'development') as any,
      shutdownGracePeriodMs: parseInt(process.env.SHUTDOWN_GRACE_MS || '10000'),
    },
  };

  return ConfigSchema.parse(raw);
}
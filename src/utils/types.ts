import Decimal from 'decimal.js';

// ============================================
// Core Domain Types
// ============================================

export type Address = `0x${string}`;
export type TxHash = `0x${string}`;
export type BlockNumber = bigint;

export enum ChainId {
  ETHEREUM = 1,
  ARBITRUM = 42161,
  BASE = 8453,
  OPTIMISM = 10,
  BSC = 56,
  HYPERLIQUID = 999,
}

// ============================================
// Execution Types
// ============================================

export enum OrderSide {
  BUY = 'BUY',
  SELL = 'SELL',
}

export enum OrderType {
  MARKET = 'MARKET',
  LIMIT = 'LIMIT',
  IOC = 'IOC', // Immediate or Cancel
  FOK = 'FOK', // Fill or Kill
}

export enum ExecutionStatus {
  PENDING = 'PENDING',
  SUBMITTED = 'SUBMITTED',
  CONFIRMED = 'CONFIRMED',
  FAILED = 'FAILED',
  TIMEOUT = 'TIMEOUT',
  REPLACED = 'REPLACED',
  CANCELLED = 'CANCELLED',
}

export interface ExecutionOrder {
  id: string;
  timestamp: number;
  asset: string;
  side: OrderSide;
  type: OrderType;
  size: Decimal;
  price?: Decimal;
  slippageBps: number;
  maxGasPrice?: bigint;
  deadline?: number;
  metadata?: Record<string, unknown>;
}

export interface ExecutionResult {
  orderId: string;
  status: ExecutionStatus;
  txHash?: TxHash;
  blockNumber?: BlockNumber;
  gasUsed?: bigint;
  gasPrice?: bigint;
  effectivePrice?: Decimal;
  filledSize?: Decimal;
  slippageActualBps?: number;
  latencyMs: number;
  error?: string;
  retryCount: number;
  timestamp: number;
}

// ============================================
// Transaction Lifecycle Types
// ============================================

export enum TxnPhase {
  CREATED = 'CREATED',
  SIGNED = 'SIGNED',
  BROADCAST = 'BROADCAST',
  MEMPOOL = 'MEMPOOL',
  INCLUDED = 'INCLUDED',
  CONFIRMED = 'CONFIRMED',
  FINALIZED = 'FINALIZED',
  FAILED = 'FAILED',
  DROPPED = 'DROPPED',
  REPLACED = 'REPLACED',
}

export interface TxnLifecycleEvent {
  txHash: TxHash;
  phase: TxnPhase;
  timestamp: number;
  blockNumber?: BlockNumber;
  gasUsed?: bigint;
  error?: string;
  metadata?: Record<string, unknown>;
}

export interface PendingTransaction {
  hash: TxHash;
  nonce: number;
  from: Address;
  to: Address;
  value: bigint;
  data: string;
  gasLimit: bigint;
  gasPrice?: bigint;
  maxFeePerGas?: bigint;
  maxPriorityFeePerGas?: bigint;
  chainId: number;
  submittedAt: number;
  phase: TxnPhase;
  retryCount: number;
  orderId?: string;
}

// ============================================
// Market Data Types
// ============================================

export interface OrderbookLevel {
  price: Decimal;
  size: Decimal;
  orders: number;
}

export interface OrderbookSnapshot {
  asset: string;
  timestamp: number;
  bids: OrderbookLevel[];
  asks: OrderbookLevel[];
  sequence: number;
}

export interface Trade {
  asset: string;
  price: Decimal;
  size: Decimal;
  side: OrderSide;
  timestamp: number;
  txHash?: TxHash;
}

export interface MarketState {
  asset: string;
  midPrice: Decimal;
  bestBid: Decimal;
  bestAsk: Decimal;
  spread: Decimal;
  spreadBps: number;
  volume24h: Decimal;
  lastTradePrice: Decimal;
  lastTradeTimestamp: number;
  lastUpdated: number;
}

// ============================================
// Liquidity Types
// ============================================

export interface LiquidityPool {
  address: Address;
  token0: Address;
  token1: Address;
  reserve0: bigint;
  reserve1: bigint;
  fee: number; // basis points
  dex: string;
  lastUpdated: number;
}

export interface SwapRoute {
  path: Address[];
  pools: LiquidityPool[];
  expectedOutput: Decimal;
  priceImpactBps: number;
  gasEstimate: bigint;
}

export interface LiquidityAnalysis {
  asset: string;
  totalBidLiquidity: Decimal;
  totalAskLiquidity: Decimal;
  bidDepthAtBps: Map<number, Decimal>; // depth at X bps from mid
  askDepthAtBps: Map<number, Decimal>;
  estimatedSlippage: (size: Decimal, side: OrderSide) => number; // returns bps
}

// ============================================
// Block & Chain State Types
// ============================================

export interface BlockInfo {
  number: BlockNumber;
  hash: string;
  parentHash: string;
  timestamp: number;
  gasLimit: bigint;
  gasUsed: bigint;
  baseFeePerGas?: bigint;
  transactionCount: number;
}

export interface ChainState {
  latestBlock: BlockNumber;
  confirmedBlock: BlockNumber;
  baseFee: bigint;
  pendingTxnCount: number;
  lastSyncTimestamp: number;
  isHealthy: boolean;
  rpcLatencyMs: number;
}

// ============================================
// Event System Types
// ============================================

export enum SystemEvent {
  BLOCK_NEW = 'block:new',
  BLOCK_REORG = 'block:reorg',
  TXN_SUBMITTED = 'txn:submitted',
  TXN_CONFIRMED = 'txn:confirmed',
  TXN_FAILED = 'txn:failed',
  TXN_DROPPED = 'txn:dropped',
  TXN_REPLACED = 'txn:replaced',
  ORDERBOOK_UPDATE = 'orderbook:update',
  TRADE_NEW = 'trade:new',
  EXECUTION_START = 'execution:start',
  EXECUTION_COMPLETE = 'execution:complete',
  STATE_SYNC = 'state:sync',
  STATE_DESYNC = 'state:desync',
  RPC_ERROR = 'rpc:error',
  RPC_FAILOVER = 'rpc:failover',
  WS_CONNECTED = 'ws:connected',
  WS_DISCONNECTED = 'ws:disconnected',
  WS_RECONNECTING = 'ws:reconnecting',
  HEALTH_CHECK = 'health:check',
  SYSTEM_SHUTDOWN = 'system:shutdown',
}

export interface SystemEventPayload {
  event: SystemEvent;
  timestamp: number;
  data: unknown;
  source: string;
}

// ============================================
// Error Types
// ============================================

export class HyperFlowError extends Error {
  constructor(
    message: string,
    public readonly code: string,
    public readonly recoverable: boolean,
    public readonly metadata?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'HyperFlowError';
  }
}

export class RpcError extends HyperFlowError {
  constructor(message: string, metadata?: Record<string, unknown>) {
    super(message, 'RPC_ERROR', true, metadata);
    this.name = 'RpcError';
  }
}

export class ExecutionError extends HyperFlowError {
  constructor(message: string, recoverable: boolean, metadata?: Record<string, unknown>) {
    super(message, 'EXECUTION_ERROR', recoverable, metadata);
    this.name = 'ExecutionError';
  }
}

export class StateError extends HyperFlowError {
  constructor(message: string, metadata?: Record<string, unknown>) {
    super(message, 'STATE_ERROR', true, metadata);
    this.name = 'StateError';
  }
}
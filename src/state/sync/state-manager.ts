import { LRUCache } from 'lru-cache';
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { RpcManager } from '../../ingestion/rpc/rpc-manager';
import {
  SystemEvent,
  ChainState,
  Address,
  BlockNumber,
  StateError,
} from '../../utils/types';

const logger = createLogger('StateManager');

interface StateManagerConfig {
  syncIntervalMs: number;
  cacheMaxSize: number;
  cacheTtlMs: number;
  maxBlockLag: number;
  snapshotIntervalMs: number;
}

interface AccountState {
  address: Address;
  balance: bigint;
  nonce: number;
  lastUpdatedBlock: BlockNumber;
  lastUpdatedTimestamp: number;
}

interface TokenBalance {
  token: Address;
  holder: Address;
  balance: bigint;
  lastUpdatedBlock: BlockNumber;
}

export class StateManager {
  private chainState: ChainState = {
    latestBlock: 0n,
    confirmedBlock: 0n,
    baseFee: 0n,
    pendingTxnCount: 0,
    lastSyncTimestamp: 0,
    isHealthy: false,
    rpcLatencyMs: 0,
  };

  private accountCache: LRUCache<string, AccountState>;
  private tokenBalanceCache: LRUCache<string, TokenBalance>;
  private contractStateCache: LRUCache<string, object>;
  private syncInterval?: NodeJS.Timeout;
  private snapshotInterval?: NodeJS.Timeout;
  private stateSnapshots: Array<{ timestamp: number; state: ChainState }> = [];
  private isShuttingDown: boolean = false;

  constructor(
    private config: StateManagerConfig,
    private rpcManager: RpcManager,
    private eventBus: EventBus,
  ) {
    this.accountCache = new LRUCache({
      max: config.cacheMaxSize,
      ttl: config.cacheTtlMs,
    });

    this.tokenBalanceCache = new LRUCache({
      max: config.cacheMaxSize * 5, // More token balances than accounts
      ttl: config.cacheTtlMs,
    });

   this.contractStateCache = new LRUCache<string, object>({
  max: config.cacheMaxSize,
  ttl: config.cacheTtlMs / 2,
});

    // Listen for new blocks to trigger state updates
    this.eventBus.on(SystemEvent.BLOCK_NEW, async (payload) => {
      const data = payload.data as { blockNumber: string };
      const blockNumber = BigInt(data.blockNumber);
      await this.onNewBlock(blockNumber);
    });

    // Listen for reorgs to invalidate state
    this.eventBus.on(SystemEvent.BLOCK_REORG, async (payload) => {
      const data = payload.data as { depth: number; blockNumber: string };
      await this.handleReorg(data.depth, BigInt(data.blockNumber));
    });
  }

  async start(): Promise<void> {
    logger.info('Starting state manager');

    // Initial sync
    await this.syncChainState();

    // Periodic sync
    this.syncInterval = setInterval(async () => {
      if (!this.isShuttingDown) {
        try {
          await this.syncChainState();
        } catch (error) {
          logger.error('State sync error', { error: (error as Error).message });
        }
      }
    }, this.config.syncIntervalMs);

    // Periodic snapshots
    this.snapshotInterval = setInterval(() => {
      this.takeSnapshot();
    }, this.config.snapshotIntervalMs);

    logger.info('State manager started');
  }

  private async syncChainState(): Promise<void> {
    const startTime = performance.now();

    try {
      const [blockNumber, gasPrice] = await Promise.all([
        this.rpcManager.getBlockNumber(),
        this.rpcManager.getGasPrice(),
      ]);

      const latencyMs = performance.now() - startTime;

      const previousBlock = this.chainState.latestBlock;
      const blockLag = previousBlock > 0n
        ? Number(blockNumber - previousBlock)
        : 0;

      this.chainState = {
        latestBlock: blockNumber,
        confirmedBlock: blockNumber > 1n ? blockNumber - 1n : 0n,
        baseFee: gasPrice,
        pendingTxnCount: this.chainState.pendingTxnCount,
        lastSyncTimestamp: Date.now(),
        isHealthy: blockLag <= this.config.maxBlockLag,
        rpcLatencyMs: latencyMs,
      };

      if (blockLag > this.config.maxBlockLag && previousBlock > 0n) {
        logger.warn('State desync detected', {
          lag: blockLag,
          latestBlock: blockNumber.toString(),
        });

        this.eventBus.emit(
          SystemEvent.STATE_DESYNC,
          { lag: blockLag, latestBlock: blockNumber.toString() },
          'StateManager',
        );
      }

      this.eventBus.emit(
        SystemEvent.STATE_SYNC,
        {
          latestBlock: blockNumber.toString(),
          baseFee: gasPrice.toString(),
          latencyMs: latencyMs.toFixed(2),
          isHealthy: this.chainState.isHealthy,
        },
        'StateManager',
      );
    } catch (error) {
      this.chainState.isHealthy = false;
      throw new StateError(`Chain state sync failed: ${(error as Error).message}`);
    }
  }

  private async onNewBlock(blockNumber: BlockNumber): Promise<void> {
    this.chainState.latestBlock = blockNumber;
    this.chainState.lastSyncTimestamp = Date.now();

    // Invalidate stale account states
    for (const [key, state] of this.accountCache.entries()) {
      if (state && blockNumber - state.lastUpdatedBlock > 10n) {
        this.accountCache.delete(key);
      }
    }
  }

  private async handleReorg(depth: number, blockNumber: BlockNumber): Promise<void> {
    logger.warn(`Handling reorg: depth=${depth}, block=${blockNumber}`);

    // Invalidate all caches affected by reorg
    const reorgBlock = blockNumber - BigInt(depth);

    for (const [key, state] of this.accountCache.entries()) {
      if (state && state.lastUpdatedBlock >= reorgBlock) {
        this.accountCache.delete(key);
      }
    }

    for (const [key, balance] of this.tokenBalanceCache.entries()) {
      if (balance && balance.lastUpdatedBlock >= reorgBlock) {
        this.tokenBalanceCache.delete(key);
      }
    }

    // Clear contract state cache entirely on reorg
    this.contractStateCache.clear();

    logger.info('Caches invalidated after reorg');
  }

  // ============================================
  // Account State Management
  // ============================================

  async getAccountState(address: Address, forceRefresh: boolean = false): Promise<AccountState> {
    const cacheKey = address.toLowerCase();

    if (!forceRefresh) {
      const cached = this.accountCache.get(cacheKey);
      if (cached) return cached;
    }

    const [balance, nonce] = await Promise.all([
      this.rpcManager.getBalance(address),
      this.rpcManager.getTransactionCount(address),
    ]);

    const state: AccountState = {
      address,
      balance,
      nonce,
      lastUpdatedBlock: this.chainState.latestBlock,
      lastUpdatedTimestamp: Date.now(),
    };

    this.accountCache.set(cacheKey, state);
    return state;
  }

  async getNextNonce(address: Address): Promise<number> {
    const state = await this.getAccountState(address, true);
    return state.nonce;
  }

  // ============================================
  // Token Balance Management
  // ============================================

  async getTokenBalance(
    token: Address,
    holder: Address,
    forceRefresh: boolean = false,
  ): Promise<bigint> {
    const cacheKey = `${token.toLowerCase()}:${holder.toLowerCase()}`;

    if (!forceRefresh) {
      const cached = this.tokenBalanceCache.get(cacheKey);
      if (cached) return cached.balance;
    }

    // ERC20 balanceOf call
    const data = await this.rpcManager.call({
      to: token,
      data: `0x70a08231000000000000000000000000${holder.slice(2)}` as `0x${string}`,
    });

    const balance = BigInt(data);

    this.tokenBalanceCache.set(cacheKey, {
      token,
      holder,
      balance,
      lastUpdatedBlock: this.chainState.latestBlock,
    });

    return balance;
  }

  // ============================================
  // Contract State
  // ============================================

  async getContractState(
    address: Address,
    callData: `0x${string}`,
    cacheKey?: string,
  ): Promise<`0x${string}`> {
    const key = cacheKey || `${address}:${callData}`;

    const cached = this.contractStateCache.get(key);
    if (cached) return cached as unknown as `0x${string}`;

    const result = await this.rpcManager.call({
      to: address,
      data: callData,
    });

    this.contractStateCache.set(key, { value: result });
    return result;
  }

  // ============================================
  // Snapshots
  // ============================================

  private takeSnapshot(): void {
    this.stateSnapshots.push({
      timestamp: Date.now(),
      state: { ...this.chainState },
    });

    // Keep last 100 snapshots
    if (this.stateSnapshots.length > 100) {
      this.stateSnapshots = this.stateSnapshots.slice(-100);
    }
  }

  // ============================================
  // Accessors
  // ============================================

  getChainState(): ChainState {
    return { ...this.chainState };
  }

  isHealthy(): boolean {
    return this.chainState.isHealthy;
  }

  getStats(): Record<string, unknown> {
    return {
      chainState: {
        ...this.chainState,
        latestBlock: this.chainState.latestBlock.toString(),
        confirmedBlock: this.chainState.confirmedBlock.toString(),
        baseFee: this.chainState.baseFee.toString(),
      },
      caches: {
        accounts: this.accountCache.size,
        tokenBalances: this.tokenBalanceCache.size,
        contractState: this.contractStateCache.size,
      },
      snapshots: this.stateSnapshots.length,
    };
  }

  async stop(): Promise<void> {
    this.isShuttingDown = true;
    if (this.syncInterval) clearInterval(this.syncInterval);
    if (this.snapshotInterval) clearInterval(this.snapshotInterval);
    logger.info('State manager stopped');
  }
}
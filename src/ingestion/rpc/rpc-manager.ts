import { createPublicClient, createWalletClient, http, webSocket, PublicClient, WalletClient, Chain, Transport, Account, fallback } from 'viem';
import { privateKeyToAccount } from 'viem/accounts';
import { createLogger } from '../../utils/logger';
import { LatencyTracker, CircuitBreaker, RateCounter } from '../../utils/timing';
import { EventBus } from '../../utils/event-bus';
import { SystemEvent, RpcError, BlockNumber, Address, TxHash } from '../../utils/types';

const logger = createLogger('RpcManager');

export interface RpcManagerConfig {
  primaryUrl: string;
  fallbackUrls: string[];
  wsUrl?: string;
  timeoutMs: number;
  maxRetries: number;
  rateLimitPerSecond: number;
  batchSize: number;
  chain: Chain;
}

interface RpcEndpointState {
  url: string;
  isHealthy: boolean;
  latencyTracker: LatencyTracker;
  circuitBreaker: CircuitBreaker;
  rateCounter: RateCounter;
  errorCount: number;
  lastErrorTime?: number;
  lastSuccessTime?: number;
}

export class RpcManager {
  private publicClient!: PublicClient;
  private walletClient?: WalletClient;
  private endpoints: Map<string, RpcEndpointState> = new Map();
  private currentEndpointUrl: string;
  private healthCheckInterval?: NodeJS.Timeout;
  private isShuttingDown: boolean = false;

  constructor(
    private config: RpcManagerConfig,
    private eventBus: EventBus,
  ) {
    this.currentEndpointUrl = config.primaryUrl;
    this.initializeEndpoints();
  }

  private initializeEndpoints(): void {
    const allUrls = [this.config.primaryUrl, ...this.config.fallbackUrls];

    for (const url of allUrls) {
      this.endpoints.set(url, {
        url,
        isHealthy: true,
        latencyTracker: new LatencyTracker(200),
        circuitBreaker: new CircuitBreaker(5, 30000),
        rateCounter: new RateCounter(1000),
        errorCount: 0,
      });
    }
  }

  async initialize(privateKey?: string): Promise<void> {
    logger.info('Initializing RPC Manager');

    // Create transport with fallback
    const transports = [this.config.primaryUrl, ...this.config.fallbackUrls].map((url) =>
      http(url, {
        timeout: this.config.timeoutMs,
        retryCount: this.config.maxRetries,
        retryDelay: 1000,
        batch: {
          batchSize: this.config.batchSize,
          wait: 10,
        },
      }),
    );

    const transport = fallback(transports, {
      rank: true,
      retryCount: this.config.maxRetries,
    });

    this.publicClient = createPublicClient({
      chain: this.config.chain,
      transport,
    });

    if (privateKey) {
      const account = privateKeyToAccount(privateKey as `0x${string}`);
      this.walletClient = createWalletClient({
        chain: this.config.chain,
        transport,
        account,
      });
    }

    // Verify connection
    try {
      const blockNumber = await this.publicClient.getBlockNumber();
      logger.info(`RPC connected, current block: ${blockNumber}`);
    } catch (error) {
      throw new RpcError(`Failed to connect to RPC: ${(error as Error).message}`);
    }

    // Start health checks
    this.startHealthChecks();
  }

  private startHealthChecks(): void {
    this.healthCheckInterval = setInterval(async () => {
      if (this.isShuttingDown) return;

      for (const [url, state] of this.endpoints) {
        try {
          const client = createPublicClient({
            chain: this.config.chain,
            transport: http(url, { timeout: 5000 }),
          });

          const { result, latencyMs } = await state.latencyTracker.measure(
            () => client.getBlockNumber(),
          );

          state.isHealthy = true;
          state.lastSuccessTime = Date.now();
          state.latencyTracker.record(latencyMs);

        } catch (error) {
          state.isHealthy = false;
          state.errorCount++;
          state.lastErrorTime = Date.now();

          logger.warn(`RPC endpoint unhealthy: ${url}`, {
            error: (error as Error).message,
            errorCount: state.errorCount,
          });
        }
      }

      // Check if current endpoint is healthy, failover if not
      const currentState = this.endpoints.get(this.currentEndpointUrl);
      if (currentState && !currentState.isHealthy) {
        await this.failover();
      }
    }, 10000);
  }

  private async failover(): Promise<void> {
    const healthyEndpoints = Array.from(this.endpoints.values())
      .filter((s) => s.isHealthy && s.url !== this.currentEndpointUrl)
      .sort((a, b) => {
        const aStats = a.latencyTracker.getStats();
        const bStats = b.latencyTracker.getStats();
        return aStats.median - bStats.median;
      });

    if (healthyEndpoints.length === 0) {
      logger.error('No healthy RPC endpoints available');
      return;
    }

    const newEndpoint = healthyEndpoints[0];
    logger.warn(`Failing over RPC: ${this.currentEndpointUrl} -> ${newEndpoint.url}`);

    this.currentEndpointUrl = newEndpoint.url;

    this.eventBus.emit(
      SystemEvent.RPC_FAILOVER,
      { from: this.currentEndpointUrl, to: newEndpoint.url },
      'RpcManager',
    );
  }

  // ============================================
  // Core RPC Methods with Instrumentation
  // ============================================

  async getBlockNumber(): Promise<BlockNumber> {
    return this.executeWithTracking('getBlockNumber', () =>
      this.publicClient.getBlockNumber(),
    );
  }

  async getBlock(blockNumber?: BlockNumber) {
    return this.executeWithTracking('getBlock', () =>
      this.publicClient.getBlock({
        blockNumber,
        includeTransactions: true,
      }),
    );
  }

  async getBalance(address: Address): Promise<bigint> {
    return this.executeWithTracking('getBalance', () =>
      this.publicClient.getBalance({ address }),
    );
  }

  async getTransactionReceipt(hash: TxHash) {
    return this.executeWithTracking('getTransactionReceipt', () =>
      this.publicClient.getTransactionReceipt({ hash }),
    );
  }

  async getTransactionCount(address: Address): Promise<number> {
    return this.executeWithTracking('getTransactionCount', () =>
      this.publicClient.getTransactionCount({ address }),
    );
  }

  async estimateGas(params: {
    to: Address;
    data?: `0x${string}`;
    value?: bigint;
    from?: Address;
  }): Promise<bigint> {
    return this.executeWithTracking('estimateGas', () =>
      this.publicClient.estimateGas(params),
    );
  }

  async getGasPrice(): Promise<bigint> {
    return this.executeWithTracking('getGasPrice', () =>
      this.publicClient.getGasPrice(),
    );
  }

  async call(params: {
    to: Address;
    data: `0x${string}`;
    blockNumber?: BlockNumber;
  }): Promise<`0x${string}`> {
    return this.executeWithTracking('call', () =>
      this.publicClient.call(params).then(r => r.data || '0x' as `0x${string}`),
    );
  }

  async sendTransaction(params: {
    to: Address;
    data?: `0x${string}`;
    value?: bigint;
    gas?: bigint;
    maxFeePerGas?: bigint;
    maxPriorityFeePerGas?: bigint;
    nonce?: number;
  }): Promise<TxHash> {
    if (!this.walletClient) {
      throw new RpcError('Wallet client not initialized');
    }

    return this.executeWithTracking('sendTransaction', () =>
      this.walletClient!.sendTransaction(params as any),
    );
  }

  async simulateContract(params: {
    address: Address;
    abi: unknown[];
    functionName: string;
    args?: unknown[];
    value?: bigint;
  }) {
    return this.executeWithTracking('simulateContract', () =>
      this.publicClient.simulateContract(params as any),
    );
  }

  async watchBlocks(callback: (block: any) => void) {
    return this.publicClient.watchBlockNumber({
      onBlockNumber: async (blockNumber) => {
        try {
          const block = await this.getBlock(blockNumber);
          callback(block);
        } catch (error) {
          logger.error('Error fetching block in watcher', {
            blockNumber: blockNumber.toString(),
            error: (error as Error).message,
          });
        }
      },
      onError: (error) => {
        logger.error('Block watcher error', { error: error.message });
      },
    });
  }

  // ============================================
  // Batch Operations
  // ============================================

  async multicall(contracts: Array<{
    address: Address;
    abi: unknown[];
    functionName: string;
    args?: unknown[];
  }>) {
    return this.executeWithTracking('multicall', () =>
      this.publicClient.multicall({ contracts: contracts as any }),
    );
  }

  // ============================================
  // Instrumentation Wrapper
  // ============================================

  private async executeWithTracking<T>(
    method: string,
    fn: () => Promise<T>,
  ): Promise<T> {
    const endpointState = this.endpoints.get(this.currentEndpointUrl);
    if (!endpointState) {
      throw new RpcError('No RPC endpoint configured');
    }

    // Rate limiting
    if (endpointState.rateCounter.getRatePerSecond() > this.config.rateLimitPerSecond) {
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    endpointState.rateCounter.increment();

    try {
      const { result, latencyMs } = await endpointState.latencyTracker.measure(fn);

      if (latencyMs > 2000) {
        logger.warn(`Slow RPC call: ${method}`, { latencyMs: latencyMs.toFixed(2) });
      }

      return result;
    } catch (error) {
      endpointState.errorCount++;
      endpointState.lastErrorTime = Date.now();

      this.eventBus.emit(
        SystemEvent.RPC_ERROR,
        { method, endpoint: this.currentEndpointUrl, error: (error as Error).message },
        'RpcManager',
      );

      throw new RpcError(`RPC ${method} failed: ${(error as Error).message}`, {
        method,
        endpoint: this.currentEndpointUrl,
      });
    }
  }

  // ============================================
  // Accessors
  // ============================================

  getPublicClient(): PublicClient {
    return this.publicClient;
  }

  getWalletClient(): WalletClient | undefined {
    return this.walletClient;
  }

  getEndpointStats(): Record<string, unknown> {
    const stats: Record<string, unknown> = {};
    for (const [url, state] of this.endpoints) {
      stats[url] = {
        isHealthy: state.isHealthy,
        latency: state.latencyTracker.getStats(),
        errorCount: state.errorCount,
        requestsPerSecond: state.rateCounter.getRatePerSecond(),
        circuitBreakerState: state.circuitBreaker.getState(),
        lastErrorTime: state.lastErrorTime,
        lastSuccessTime: state.lastSuccessTime,
      };
    }
    return stats;
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
    }
    logger.info('RPC Manager shut down');
  }
}
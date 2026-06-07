import { createLogger } from './utils/logger';
import { EventBus, globalEventBus } from './utils/event-bus';
import { SystemEvent } from './utils/types';
import { loadConfig } from '../config/default';
import { WebSocketManager } from './ingestion/websocket/ws-manager';
import { RpcManager } from './ingestion/rpc/rpc-manager';
import { BlockPipeline } from './ingestion/pipeline/block-pipeline';
import { StateManager } from './state/sync/state-manager';
import { TransactionLifecycleManager } from './transactions/lifecycle/txn-manager';
import { ExecutionEngine } from './execution/engine/execution-engine';
import { OrderbookManager } from './orderbook/aggregator/orderbook-manager';
import { MetricsCollector } from './metrics/latency/metrics-collector';
import { defineChain } from 'viem';

const logger = createLogger('Main');

// Define Hyperliquid EVM chain
const hyperliquidEvm = defineChain({
  id: 999,
  name: 'Hyperliquid EVM',
  nativeCurrency: { name: 'ETH', symbol: 'ETH', decimals: 18 },
  rpcUrls: {
    default: { http: ['https://rpc.hyperliquid.xyz/evm'] },
  },
});

class HyperFlowApp {
  private eventBus: EventBus;
  private wsManager!: WebSocketManager;
  private rpcManager!: RpcManager;
  private blockPipeline!: BlockPipeline;
  private stateManager!: StateManager;
  private txnManager!: TransactionLifecycleManager;
  private executionEngine!: ExecutionEngine;
  private orderbookManager!: OrderbookManager;
  private metricsCollector!: MetricsCollector;
  private isRunning: boolean = false;

  constructor() {
    this.eventBus = globalEventBus;
  }

  async start(): Promise<void> {
    logger.info('=== HyperFlow Execution Engine Starting ===');

    const config = loadConfig();
    logger.info('Configuration loaded', { env: config.system.nodeEnv });

    // 1. Initialize Metrics
    this.metricsCollector = new MetricsCollector(this.eventBus);
    if (config.metrics.enabled) {
      await this.metricsCollector.startServer(config.metrics.port);
    }

    // 2. Initialize WebSocket Manager
    this.wsManager = new WebSocketManager(
      {
        endpoints: [config.hyperliquid.wsEndpoint].filter(Boolean),
        reconnectIntervalMs: 1000,
        maxReconnectAttempts: 50,
        pingIntervalMs: 30000,
        pongTimeoutMs: 10000,
        messageBufferSize: 10000,
      },
      this.eventBus,
    );

    // 3. Initialize RPC Manager
    this.rpcManager = new RpcManager(
      {
        primaryUrl: config.rpc.primary,
        fallbackUrls: config.rpc.fallbacks,
        wsUrl: config.rpc.wsEndpoint,
        timeoutMs: config.rpc.timeoutMs,
        maxRetries: config.rpc.maxRetries,
        rateLimitPerSecond: config.rpc.rateLimitPerSecond,
        batchSize: config.rpc.batchSize,
        chain: hyperliquidEvm,
      },
      this.eventBus,
    );

    await this.rpcManager.initialize(process.env.PRIVATE_KEY);

    // 4. Connect WebSocket
    try {
      await this.wsManager.connect();
    } catch (error) {
      logger.warn('WebSocket connection failed, continuing with RPC only', {
        error: (error as Error).message,
      });
    }

    // 5. Initialize State Manager
    this.stateManager = new StateManager(
      {
        syncIntervalMs: config.state.syncIntervalMs,
        cacheMaxSize: config.state.cacheMaxSize,
        cacheTtlMs: config.state.cacheTtlMs,
        maxBlockLag: config.state.maxBlockLag,
        snapshotIntervalMs: config.state.snapshotIntervalMs,
      },
      this.rpcManager,
      this.eventBus,
    );

    await this.stateManager.start();

    // 6. Initialize Block Pipeline
    this.blockPipeline = new BlockPipeline(
      {
        pollIntervalMs: 500,
        maxBlockLag: config.state.maxBlockLag,
        reorgDetection: true,
        reorgDepth: 10,
        batchProcessSize: 10,
      },
      this.rpcManager,
      this.eventBus,
    );

    // 7. Initialize Transaction Lifecycle Manager
    this.txnManager = new TransactionLifecycleManager(
      {
        maxConcurrentTxns: config.execution.maxConcurrentTxns,
        maxPendingTxns: config.execution.maxPendingTxns,
        txnTimeoutMs: config.execution.txnTimeoutMs,
        confirmationBlocks: config.execution.confirmationBlocks,
        retryDelayMs: config.execution.retryDelayMs,
        maxRetries: config.execution.maxRetries,
        gasBumpPercentage: 15,
        stuckTxnThresholdMs: 60000,
      },
      this.rpcManager,
      this.stateManager,
      this.eventBus,
    );

    await this.txnManager.start();

    // 8. Initialize Execution Engine
    this.executionEngine = new ExecutionEngine(
      {
        maxConcurrentExecutions: config.execution.maxConcurrentTxns,
        defaultSlippageBps: config.execution.slippageToleranceBps,
        maxSlippageBps: 500,
        simulateBeforeExecute: true,
        dryRun: config.system.nodeEnv === 'development',
      },
      this.txnManager,
      this.stateManager,
      this.eventBus,
    );

    // 9. Initialize Orderbook Manager
    this.orderbookManager = new OrderbookManager(
      {
        assets: ['ETH', 'BTC', 'SOL', 'ARB'],
        depthLevels: 20,
        updateThrottleMs: 100,
        staleThresholdMs: 10000,
      },
      this.wsManager,
      this.eventBus,
    );

    await this.orderbookManager.start();

    // 10. Start Block Pipeline (after all listeners registered)
    await this.blockPipeline.start();

    // 11. Setup periodic metrics update
    this.startMetricsLoop();

    // 12. Setup graceful shutdown
    this.setupShutdownHandlers();

    this.isRunning = true;

    logger.info('=== HyperFlow Execution Engine Started ===');
    logger.info('System status:', {
      rpc: 'connected',
      websocket: this.wsManager.getHealthyEndpoints().length > 0 ? 'connected' : 'fallback',
      latestBlock: this.blockPipeline.getLatestBlock().toString(),
      chainState: this.stateManager.isHealthy() ? 'healthy' : 'unhealthy',
      metricsPort: config.metrics.enabled ? config.metrics.port : 'disabled',
    });
  }

  private startMetricsLoop(): void {
    setInterval(() => {
      if (!this.isRunning) return;

      this.metricsCollector.updateGauges({
        pendingTxns: this.txnManager.getPendingTransactions().length,
        activeExecutions: this.executionEngine.getActiveExecutions().size,
        wsConnections: this.wsManager.getHealthyEndpoints().length,
      });

      // Log periodic system stats
      logger.debug('System stats', {
        block: this.blockPipeline.getStats(),
        state: this.stateManager.getStats(),
        txn: this.txnManager.getStats(),
        execution: this.executionEngine.getStats(),
        orderbook: this.orderbookManager.getStats(),
        rpc: this.rpcManager.getEndpointStats(),
        ws: this.wsManager.getStats(),
      });
    }, 10000);
  }

  private setupShutdownHandlers(): void {
    const shutdown = async (signal: string) => {
      logger.info(`Received ${signal}, initiating graceful shutdown`);
      this.isRunning = false;

      this.eventBus.emit(SystemEvent.SYSTEM_SHUTDOWN, { signal }, 'Main');

      try {
        // Stop in reverse order of dependencies
        await this.executionEngine.stop();
        await this.txnManager.stop();
        await this.blockPipeline.stop();
        await this.orderbookManager.stop();
        await this.stateManager.stop();
        await this.wsManager.shutdown();
        await this.rpcManager.shutdown();
        await this.metricsCollector.stop();

        logger.info('Graceful shutdown complete');
        process.exit(0);
      } catch (error) {
        logger.error('Error during shutdown', { error: (error as Error).message });
        process.exit(1);
      }
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));

    process.on('uncaughtException', (error) => {
      logger.error('Uncaught exception', { error: error.message, stack: error.stack });
      shutdown('uncaughtException');
    });

    process.on('unhandledRejection', (reason) => {
      logger.error('Unhandled rejection', { reason: String(reason) });
    });
  }

  // Public API for external usage
  getExecutionEngine(): ExecutionEngine {
    return this.executionEngine;
  }

  getOrderbookManager(): OrderbookManager {
    return this.orderbookManager;
  }

  getStateManager(): StateManager {
    return this.stateManager;
  }
}

// Bootstrap
const app = new HyperFlowApp();
app.start().catch((error) => {
  logger.error('Fatal: Failed to start HyperFlow', {
    error: error.message,
    stack: error.stack,
  });
  process.exit(1);
});

export { HyperFlowApp };
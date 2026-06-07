import Decimal from 'decimal.js';
import PQueue from 'p-queue';
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { TransactionLifecycleManager } from '../../transactions/lifecycle/txn-manager';
import { StateManager } from '../../state/sync/state-manager';
import {
  SystemEvent,
  ExecutionOrder,
  ExecutionResult,
  ExecutionStatus,
  OrderSide,
  OrderType,
  Address,
  TxHash,
  ExecutionError,
} from '../../utils/types';
import { LatencyTracker } from '../../utils/timing';
import { nanoid } from 'nanoid';

const logger = createLogger('ExecutionEngine');

interface ExecutionEngineConfig {
  maxConcurrentExecutions: number;
  defaultSlippageBps: number;
  maxSlippageBps: number;
  simulateBeforeExecute: boolean;
  dryRun: boolean;
}

interface ExecutionContext {
  order: ExecutionOrder;
  startTime: number;
  attempts: number;
  lastError?: string;
}

export class ExecutionEngine {
  private executionQueue: PQueue;
  private activeExecutions: Map<string, ExecutionContext> = new Map();
  private executionResults: Map<string, ExecutionResult> = new Map();
  private executionLatency: LatencyTracker;
  private orderHandlers: Map<string, (order: ExecutionOrder) => Promise<TxHash>> = new Map();
  private isShuttingDown: boolean = false;

  constructor(
    private config: ExecutionEngineConfig,
    private txnManager: TransactionLifecycleManager,
    private stateManager: StateManager,
    private eventBus: EventBus,
  ) {
    this.executionQueue = new PQueue({
      concurrency: config.maxConcurrentExecutions,
    });

    this.executionLatency = new LatencyTracker(1000);

    // Listen for transaction confirmations
    this.eventBus.on(SystemEvent.TXN_CONFIRMED, (payload) => {
      const data = payload.data as { orderId?: string; txHash: string; confirmLatencyMs: number };
      if (data.orderId) {
        this.handleExecutionConfirmed(data.orderId, data.txHash as TxHash, data.confirmLatencyMs);
      }
    });

    this.eventBus.on(SystemEvent.TXN_FAILED, (payload) => {
      const data = payload.data as { orderId?: string; txHash: string; reason: string };
      if (data.orderId) {
        this.handleExecutionFailed(data.orderId, data.reason);
      }
    });
  }

  // ============================================
  // Order Registration
  // ============================================

  registerOrderHandler(
    orderType: string,
    handler: (order: ExecutionOrder) => Promise<TxHash>,
  ): void {
    this.orderHandlers.set(orderType, handler);
    logger.info(`Order handler registered: ${orderType}`);
  }

  // ============================================
  // Order Execution
  // ============================================

  async executeOrder(order: ExecutionOrder): Promise<ExecutionResult> {
    if (this.isShuttingDown) {
      throw new ExecutionError('Engine is shutting down', false);
    }

    const context: ExecutionContext = {
      order,
      startTime: performance.now(),
      attempts: 0,
    };

    this.activeExecutions.set(order.id, context);

    this.eventBus.emit(
      SystemEvent.EXECUTION_START,
      { orderId: order.id, asset: order.asset, side: order.side, type: order.type },
      'ExecutionEngine',
    );

    try {
      const result = await this.executionQueue.add(
        () => this.processOrder(context),
        { priority: this.getOrderPriority(order) },
      );

      return result!;
    } catch (error) {
      const result: ExecutionResult = {
        orderId: order.id,
        status: ExecutionStatus.FAILED,
        latencyMs: performance.now() - context.startTime,
        error: (error as Error).message,
        retryCount: context.attempts,
        timestamp: Date.now(),
      };

      this.executionResults.set(order.id, result);
      this.activeExecutions.delete(order.id);

      return result;
    }
  }

  private async processOrder(context: ExecutionContext): Promise<ExecutionResult> {
    const { order } = context;
    context.attempts++;

    try {
      // Pre-execution checks
      await this.preExecutionChecks(order);

      // Simulation (if enabled)
      if (this.config.simulateBeforeExecute) {
        await this.simulateExecution(order);
      }

      // Dry run mode
      if (this.config.dryRun) {
        logger.info('Dry run - skipping actual execution', {
          orderId: order.id,
          asset: order.asset,
          side: order.side,
          size: order.size.toString(),
        });

        return {
          orderId: order.id,
          status: ExecutionStatus.CONFIRMED,
          latencyMs: performance.now() - context.startTime,
          retryCount: context.attempts,
          timestamp: Date.now(),
        };
      }

      // Get the appropriate handler
      const handler = this.orderHandlers.get(order.type) || this.defaultHandler.bind(this);

      // Execute
      const txHash = await handler(order);

      // Return pending result (confirmation comes via event)
      const result: ExecutionResult = {
        orderId: order.id,
        status: ExecutionStatus.SUBMITTED,
        txHash,
        latencyMs: performance.now() - context.startTime,
        retryCount: context.attempts,
        timestamp: Date.now(),
      };

      this.executionResults.set(order.id, result);
      return result;
    } catch (error) {
      const err = error as ExecutionError;

      if (err.recoverable && context.attempts < 3) {
        logger.warn('Retrying order execution', {
          orderId: order.id,
          attempt: context.attempts,
          error: err.message,
        });

        await new Promise((resolve) => setTimeout(resolve, 1000 * context.attempts));
        return this.processOrder(context);
      }

      throw error;
    }
  }

  // ============================================
  // Pre-execution Checks
  // ============================================

  private async preExecutionChecks(order: ExecutionOrder): Promise<void> {
    // Check chain state
    const chainState = this.stateManager.getChainState();
    if (!chainState.isHealthy) {
      throw new ExecutionError('Chain state is unhealthy', true, {
        rpcLatencyMs: chainState.rpcLatencyMs,
      });
    }

    // Check slippage tolerance
    if (order.slippageBps > this.config.maxSlippageBps) {
      throw new ExecutionError(
        `Slippage tolerance ${order.slippageBps}bps exceeds max ${this.config.maxSlippageBps}bps`,
        false,
      );
    }

    // Check deadline
    if (order.deadline && Date.now() > order.deadline) {
      throw new ExecutionError('Order deadline has passed', false);
    }

    logger.debug('Pre-execution checks passed', { orderId: order.id });
  }

  private async simulateExecution(order: ExecutionOrder): Promise<void> {
    logger.debug('Simulating execution', { orderId: order.id });
    // In production, this would simulate the swap/trade transaction
    // to check for reverts before spending gas
  }

  // ============================================
  // Default Order Handler
  // ============================================

  private async defaultHandler(order: ExecutionOrder): Promise<TxHash> {
    // This is a simplified handler - in production, this would construct
    // the appropriate swap/trade calldata for the target DEX/protocol
    logger.info('Executing order via default handler', {
      orderId: order.id,
      asset: order.asset,
      side: order.side,
      size: order.size.toString(),
    });

    // Build transaction data based on order type
    const txData = this.buildTransactionData(order);

    return this.txnManager.submitTransaction({
      to: txData.to,
      data: txData.data,
      value: txData.value,
      orderId: order.id,
    });
  }

  private buildTransactionData(order: ExecutionOrder): {
    to: Address;
    data: `0x${string}`;
    value: bigint;
  } {
    // This would construct actual DEX router calldata in production
    // For now, return placeholder
    return {
      to: '0x0000000000000000000000000000000000000000' as Address,
      data: '0x' as `0x${string}`,
      value: 0n,
    };
  }

  // ============================================
  // Execution Result Handlers
  // ============================================

  private handleExecutionConfirmed(
    orderId: string,
    txHash: TxHash,
    confirmLatencyMs: number,
  ): void {
    const existingResult = this.executionResults.get(orderId);
    if (existingResult) {
      existingResult.status = ExecutionStatus.CONFIRMED;
      existingResult.txHash = txHash;
      existingResult.latencyMs = confirmLatencyMs;
    }

    this.activeExecutions.delete(orderId);

    this.eventBus.emit(
      SystemEvent.EXECUTION_COMPLETE,
      { orderId, status: 'confirmed', txHash, latencyMs: confirmLatencyMs },
      'ExecutionEngine',
    );

    logger.info('Execution confirmed', { orderId, txHash, confirmLatencyMs });
  }

  private handleExecutionFailed(orderId: string, reason: string): void {
    const existingResult = this.executionResults.get(orderId);
    if (existingResult) {
      existingResult.status = ExecutionStatus.FAILED;
      existingResult.error = reason;
    }

    this.activeExecutions.delete(orderId);

    this.eventBus.emit(
      SystemEvent.EXECUTION_COMPLETE,
      { orderId, status: 'failed', reason },
      'ExecutionEngine',
    );

    logger.error('Execution failed', { orderId, reason });
  }

  // ============================================
  // Priority
  // ============================================

  private getOrderPriority(order: ExecutionOrder): number {
    // Higher number = higher priority in p-queue
    switch (order.type) {
      case OrderType.IOC:
      case OrderType.FOK:
        return 10;
      case OrderType.MARKET:
        return 5;
      case OrderType.LIMIT:
        return 1;
      default:
        return 0;
    }
  }

  // ============================================
  // Accessors
  // ============================================

  getExecutionResult(orderId: string): ExecutionResult | undefined {
    return this.executionResults.get(orderId);
  }

  getActiveExecutions(): Map<string, ExecutionContext> {
    return new Map(this.activeExecutions);
  }

  getStats(): Record<string, unknown> {
    return {
      activeExecutions: this.activeExecutions.size,
      queueSize: this.executionQueue.size,
      queuePending: this.executionQueue.pending,
      totalResults: this.executionResults.size,
      latency: this.executionLatency.getStats(),
      dryRun: this.config.dryRun,
    };
  }

  async stop(): Promise<void> {
    this.isShuttingDown = true;
    this.executionQueue.pause();
    this.executionQueue.clear();

    // Wait for active executions to complete
    while (this.activeExecutions.size > 0) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    logger.info('Execution engine stopped');
  }
}
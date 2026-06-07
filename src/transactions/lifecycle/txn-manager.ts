import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { RpcManager } from '../../ingestion/rpc/rpc-manager';
import { StateManager } from '../../state/sync/state-manager';
import {
  SystemEvent,
  PendingTransaction,
  TxnPhase,
  TxnLifecycleEvent,
  Address,
  TxHash,
  ExecutionError,
} from '../../utils/types';
import { LatencyTracker } from '../../utils/timing';
import { nanoid } from 'nanoid';

const logger = createLogger('TxnManager');

interface TxnManagerConfig {
  maxConcurrentTxns: number;
  maxPendingTxns: number;
  txnTimeoutMs: number;
  confirmationBlocks: number;
  retryDelayMs: number;
  maxRetries: number;
  gasBumpPercentage: number;
  stuckTxnThresholdMs: number;
}

interface NonceTracker {
  confirmed: number;
  pending: number;
  locked: boolean;
}

export class TransactionLifecycleManager {
  private pendingTxns: Map<TxHash, PendingTransaction> = new Map();
  private txnHistory: Map<TxHash, TxnLifecycleEvent[]> = new Map();
  private nonceTrackers: Map<Address, NonceTracker> = new Map();
  private confirmationWatchers: Map<TxHash, NodeJS.Timeout> = new Map();
  private submitLatency: LatencyTracker;
  private confirmLatency: LatencyTracker;
  private monitorInterval?: NodeJS.Timeout;
  private isShuttingDown: boolean = false;

  constructor(
    private config: TxnManagerConfig,
    private rpcManager: RpcManager,
    private stateManager: StateManager,
    private eventBus: EventBus,
  ) {
    this.submitLatency = new LatencyTracker(500);
    this.confirmLatency = new LatencyTracker(500);

    // Listen for new blocks to check confirmations
    this.eventBus.on(SystemEvent.BLOCK_NEW, async (payload) => {
      const data = payload.data as { blockNumber: string };
      await this.checkConfirmations(BigInt(data.blockNumber));
    });
  }

  async start(): Promise<void> {
    logger.info('Starting transaction lifecycle manager');

    // Monitor stuck transactions
    this.monitorInterval = setInterval(() => {
      if (!this.isShuttingDown) {
        this.monitorStuckTransactions();
      }
    }, 5000);
  }

  // ============================================
  // Transaction Submission
  // ============================================

  async submitTransaction(params: {
    to: Address;
    data?: `0x${string}`;
    value?: bigint;
    gasLimit?: bigint;
    maxFeePerGas?: bigint;
    maxPriorityFeePerGas?: bigint;
    orderId?: string;
  }): Promise<TxHash> {
    // Check limits
    if (this.pendingTxns.size >= this.config.maxPendingTxns) {
      throw new ExecutionError('Max pending transactions reached', false, {
        pending: this.pendingTxns.size,
        max: this.config.maxPendingTxns,
      });
    }

    const from = this.getSignerAddress();
    const nonce = await this.acquireNonce(from);

    try {
      // Estimate gas if not provided
      let gasLimit = params.gasLimit;
      if (!gasLimit) {
        gasLimit = await this.rpcManager.estimateGas({
          to: params.to,
          data: params.data,
          value: params.value,
          from,
        });
        gasLimit = (gasLimit * 120n) / 100n; // 20% buffer
      }

      // Get gas prices if not provided
      let maxFeePerGas = params.maxFeePerGas;
      let maxPriorityFeePerGas = params.maxPriorityFeePerGas;

      if (!maxFeePerGas) {
        const gasPrice = await this.rpcManager.getGasPrice();
        maxFeePerGas = (gasPrice * 115n) / 100n; // 15% above current
        maxPriorityFeePerGas = maxPriorityFeePerGas || gasPrice / 10n;
      }

      // Submit transaction
      const submitStart = performance.now();

      const txHash = await this.rpcManager.sendTransaction({
        to: params.to,
        data: params.data,
        value: params.value,
        gas: gasLimit,
        maxFeePerGas,
        maxPriorityFeePerGas,
        nonce,
      });

      const submitLatencyMs = performance.now() - submitStart;
      this.submitLatency.record(submitLatencyMs);

      // Track pending transaction
      const pendingTxn: PendingTransaction = {
        hash: txHash,
        nonce,
        from,
        to: params.to,
        value: params.value || 0n,
        data: params.data || '',
        gasLimit,
        maxFeePerGas,
        maxPriorityFeePerGas,
        chainId: 999, // Hyperliquid
        submittedAt: Date.now(),
        phase: TxnPhase.BROADCAST,
        retryCount: 0,
        orderId: params.orderId,
      };

      this.pendingTxns.set(txHash, pendingTxn);
      this.recordLifecycleEvent(txHash, TxnPhase.BROADCAST);

      // Start watching for confirmation
      this.watchForConfirmation(txHash);

      this.eventBus.emit(
        SystemEvent.TXN_SUBMITTED,
        {
          txHash,
          nonce,
          gasLimit: gasLimit.toString(),
          submitLatencyMs: submitLatencyMs.toFixed(2),
          orderId: params.orderId,
        },
        'TxnManager',
      );

      logger.info('Transaction submitted', {
        txHash,
        nonce,
        submitLatencyMs: submitLatencyMs.toFixed(2),
      });

      return txHash;
    } catch (error) {
      // Release nonce on failure
      this.releaseNonce(from, nonce);

      logger.error('Transaction submission failed', {
        error: (error as Error).message,
        nonce,
      });

      throw new ExecutionError(
        `Transaction submission failed: ${(error as Error).message}`,
        true,
      );
    }
  }

  // ============================================
  // Nonce Management
  // ============================================

  private async acquireNonce(address: Address): Promise<number> {
    let tracker = this.nonceTrackers.get(address);

    if (!tracker) {
      const onChainNonce = await this.stateManager.getNextNonce(address);
      tracker = {
        confirmed: onChainNonce,
        pending: onChainNonce,
        locked: false,
      };
      this.nonceTrackers.set(address, tracker);
    }

    // Wait if locked
    while (tracker.locked) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }

    tracker.locked = true;
    const nonce = tracker.pending;
    tracker.pending++;
    tracker.locked = false;

    return nonce;
  }

  private releaseNonce(address: Address, nonce: number): void {
    const tracker = this.nonceTrackers.get(address);
    if (tracker && tracker.pending === nonce + 1) {
      tracker.pending = nonce;
    }
  }

  private async resyncNonce(address: Address): Promise<void> {
    const onChainNonce = await this.stateManager.getNextNonce(address);
    const tracker = this.nonceTrackers.get(address);

    if (tracker) {
      tracker.confirmed = onChainNonce;

      // Only reset pending if no pending transactions
      const hasPendingForAddress = Array.from(this.pendingTxns.values())
        .some((tx) => tx.from === address && tx.phase !== TxnPhase.CONFIRMED);

      if (!hasPendingForAddress) {
        tracker.pending = onChainNonce;
      }
    }

    logger.debug(`Nonce resynced for ${address}: ${onChainNonce}`);
  }

  // ============================================
  // Confirmation Watching
  // ============================================

  private watchForConfirmation(txHash: TxHash): void {
    const checkConfirmation = async () => {
      try {
        const receipt = await this.rpcManager.getTransactionReceipt(txHash);

        if (receipt) {
          const pendingTxn = this.pendingTxns.get(txHash);

          if (receipt.status === 'success') {
            this.recordLifecycleEvent(txHash, TxnPhase.INCLUDED, {
              blockNumber: receipt.blockNumber,
              gasUsed: receipt.gasUsed,
            });

            // Wait for confirmation blocks
            if (pendingTxn) {
              pendingTxn.phase = TxnPhase.INCLUDED;
            }

            // Confirmation will be checked in checkConfirmations()
            return true;
          } else {
            // Transaction reverted
            this.handleTxnFailure(txHash, 'Transaction reverted');
            return true;
          }
        }

        return false;
      } catch (error) {
        // Receipt not found yet - transaction still pending
        return false;
      }
    };

    const poll = setInterval(async () => {
      const confirmed = await checkConfirmation();
      if (confirmed || this.isShuttingDown) {
        clearInterval(poll);
        this.confirmationWatchers.delete(txHash);
      }
    }, 1000);

    this.confirmationWatchers.set(txHash, poll);

    // Timeout handler
    setTimeout(() => {
      if (this.pendingTxns.has(txHash)) {
        const pendingTxn = this.pendingTxns.get(txHash)!;
        if (pendingTxn.phase === TxnPhase.BROADCAST || pendingTxn.phase === TxnPhase.MEMPOOL) {
          this.handleTxnTimeout(txHash);
        }
      }
    }, this.config.txnTimeoutMs);
  }

  private async checkConfirmations(currentBlock: bigint): Promise<void> {
    for (const [txHash, pendingTxn] of this.pendingTxns) {
      if (pendingTxn.phase === TxnPhase.INCLUDED) {
        try {
          const receipt = await this.rpcManager.getTransactionReceipt(txHash);
          if (receipt && receipt.blockNumber) {
            const confirmations = Number(currentBlock - receipt.blockNumber);

            if (confirmations >= this.config.confirmationBlocks) {
              this.handleTxnConfirmed(txHash, receipt);
            }
          }
        } catch (error) {
          // Receipt disappeared - possible reorg
          logger.warn('Receipt disappeared, possible reorg', { txHash });
          pendingTxn.phase = TxnPhase.BROADCAST;
        }
      }
    }
  }

  // ============================================
  // Transaction Status Handlers
  // ============================================

  private handleTxnConfirmed(txHash: TxHash, receipt: any): void {
    const pendingTxn = this.pendingTxns.get(txHash);
    if (!pendingTxn) return;

    const confirmLatencyMs = Date.now() - pendingTxn.submittedAt;
    this.confirmLatency.record(confirmLatencyMs);

    this.recordLifecycleEvent(txHash, TxnPhase.CONFIRMED, {
      blockNumber: receipt.blockNumber,
      gasUsed: receipt.gasUsed,
    });

    logger.info('Transaction confirmed', {
      txHash,
      blockNumber: receipt.blockNumber.toString(),
      gasUsed: receipt.gasUsed.toString(),
      confirmLatencyMs,
      orderId: pendingTxn.orderId,
    });

    this.eventBus.emit(
      SystemEvent.TXN_CONFIRMED,
      {
        txHash,
        blockNumber: receipt.blockNumber.toString(),
        gasUsed: receipt.gasUsed.toString(),
        confirmLatencyMs,
        orderId: pendingTxn.orderId,
      },
      'TxnManager',
    );

    // Cleanup
    this.pendingTxns.delete(txHash);

    // Update nonce tracker
    this.resyncNonce(pendingTxn.from).catch(() => {});
  }

  private handleTxnFailure(txHash: TxHash, reason: string): void {
    const pendingTxn = this.pendingTxns.get(txHash);
    if (!pendingTxn) return;

    this.recordLifecycleEvent(txHash, TxnPhase.FAILED, { reason });

    logger.error('Transaction failed', { txHash, reason, orderId: pendingTxn.orderId });

    this.eventBus.emit(
      SystemEvent.TXN_FAILED,
      { txHash, reason, orderId: pendingTxn.orderId },
      'TxnManager',
    );

    this.pendingTxns.delete(txHash);
  }

  private handleTxnTimeout(txHash: TxHash): void {
    const pendingTxn = this.pendingTxns.get(txHash);
    if (!pendingTxn) return;

    logger.warn('Transaction timeout', {
      txHash,
      timeoutMs: this.config.txnTimeoutMs,
      orderId: pendingTxn.orderId,
    });

    if (pendingTxn.retryCount < this.config.maxRetries) {
      this.retryTransaction(txHash, pendingTxn);
    } else {
      this.recordLifecycleEvent(txHash, TxnPhase.DROPPED, { reason: 'timeout' });

      this.eventBus.emit(
        SystemEvent.TXN_DROPPED,
        { txHash, reason: 'timeout', orderId: pendingTxn.orderId },
        'TxnManager',
      );

      this.pendingTxns.delete(txHash);
    }
  }

  // ============================================
  // Transaction Retry & Gas Bumping
  // ============================================

  private async retryTransaction(
    originalHash: TxHash,
    pendingTxn: PendingTransaction,
  ): Promise<void> {
    logger.info('Retrying transaction with gas bump', {
      originalHash,
      retryCount: pendingTxn.retryCount + 1,
    });

    try {
      // Bump gas price
      const bumpMultiplier = BigInt(100 + this.config.gasBumpPercentage);
      const newMaxFeePerGas = pendingTxn.maxFeePerGas
        ? (pendingTxn.maxFeePerGas * bumpMultiplier) / 100n
        : undefined;
      const newMaxPriorityFee = pendingTxn.maxPriorityFeePerGas
        ? (pendingTxn.maxPriorityFeePerGas * bumpMultiplier) / 100n
        : undefined;

      const newTxHash = await this.rpcManager.sendTransaction({
        to: pendingTxn.to,
        data: pendingTxn.data as `0x${string}`,
        value: pendingTxn.value,
        gas: pendingTxn.gasLimit,
        maxFeePerGas: newMaxFeePerGas,
        maxPriorityFeePerGas: newMaxPriorityFee,
        nonce: pendingTxn.nonce,
      });

      // Record replacement
      this.recordLifecycleEvent(originalHash, TxnPhase.REPLACED, {
        newTxHash,
      });

      this.eventBus.emit(
        SystemEvent.TXN_REPLACED,
        { originalHash, newTxHash, retryCount: pendingTxn.retryCount + 1 },
        'TxnManager',
      );

      // Remove old, track new
      this.pendingTxns.delete(originalHash);

      const newPendingTxn: PendingTransaction = {
        ...pendingTxn,
        hash: newTxHash,
        maxFeePerGas: newMaxFeePerGas,
        maxPriorityFeePerGas: newMaxPriorityFee,
        submittedAt: Date.now(),
        phase: TxnPhase.BROADCAST,
        retryCount: pendingTxn.retryCount + 1,
      };

      this.pendingTxns.set(newTxHash, newPendingTxn);
      this.watchForConfirmation(newTxHash);

      logger.info('Transaction replaced', { originalHash, newTxHash });
    } catch (error) {
      logger.error('Transaction retry failed', {
        originalHash,
        error: (error as Error).message,
      });

      this.handleTxnFailure(originalHash, `Retry failed: ${(error as Error).message}`);
    }
  }

  // ============================================
  // Stuck Transaction Monitor
  // ============================================

  private monitorStuckTransactions(): void {
    const now = Date.now();

    for (const [txHash, pendingTxn] of this.pendingTxns) {
      const age = now - pendingTxn.submittedAt;

      if (age > this.config.stuckTxnThresholdMs) {
        if (
          pendingTxn.phase === TxnPhase.BROADCAST ||
          pendingTxn.phase === TxnPhase.MEMPOOL
        ) {
          logger.warn('Stuck transaction detected', {
            txHash,
            ageMs: age,
            phase: pendingTxn.phase,
            nonce: pendingTxn.nonce,
          });

          if (pendingTxn.retryCount < this.config.maxRetries) {
            this.retryTransaction(txHash, pendingTxn);
          }
        }
      }
    }
  }

  // ============================================
  // Lifecycle Event Recording
  // ============================================

  private recordLifecycleEvent(
    txHash: TxHash,
    phase: TxnPhase,
    metadata?: Record<string, unknown>,
  ): void {
    const event: TxnLifecycleEvent = {
      txHash,
      phase,
      timestamp: Date.now(),
      blockNumber: metadata?.blockNumber as bigint | undefined,
      gasUsed: metadata?.gasUsed as bigint | undefined,
      error: metadata?.reason as string | undefined,
      metadata,
    };

    const history = this.txnHistory.get(txHash) || [];
    history.push(event);
    this.txnHistory.set(txHash, history);

    // Update pending transaction phase
    const pendingTxn = this.pendingTxns.get(txHash);
    if (pendingTxn) {
      pendingTxn.phase = phase;
    }
  }

  // ============================================
  // Accessors
  // ============================================

  private getSignerAddress(): Address {
    const walletClient = this.rpcManager.getWalletClient();
    if (!walletClient?.account) {
      throw new ExecutionError('No wallet client configured', false);
    }
    return walletClient.account.address;
  }

  getPendingTransactions(): PendingTransaction[] {
    return Array.from(this.pendingTxns.values());
  }

  getTransactionHistory(txHash: TxHash): TxnLifecycleEvent[] {
    return this.txnHistory.get(txHash) || [];
  }

  getStats(): Record<string, unknown> {
    return {
      pendingCount: this.pendingTxns.size,
      historySize: this.txnHistory.size,
      submitLatency: this.submitLatency.getStats(),
      confirmLatency: this.confirmLatency.getStats(),
      nonceTrackers: Object.fromEntries(this.nonceTrackers),
    };
  }

  async stop(): Promise<void> {
    this.isShuttingDown = true;
    if (this.monitorInterval) clearInterval(this.monitorInterval);

    for (const [_, watcher] of this.confirmationWatchers) {
      clearInterval(watcher);
    }

    logger.info('Transaction lifecycle manager stopped');
  }
}
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { RpcManager } from '../rpc/rpc-manager';
import { SystemEvent, BlockInfo, BlockNumber } from '../../utils/types';
import { LatencyTracker } from '../../utils/timing';

const logger = createLogger('BlockPipeline');

interface BlockPipelineConfig {
  pollIntervalMs: number;
  maxBlockLag: number;
  reorgDetection: boolean;
  reorgDepth: number;
  batchProcessSize: number;
}

interface ProcessedBlock extends BlockInfo {
  processedAt: number;
  processingLatencyMs: number;
  events: unknown[];
}

export class BlockPipeline {
  private latestProcessedBlock: BlockNumber = 0n;
  private blockCache: Map<string, BlockInfo> = new Map(); // hash -> block
  private blockNumberCache: Map<string, BlockNumber> = new Map(); // number -> hash
  private pollInterval?: NodeJS.Timeout;
  private isProcessing: boolean = false;
  private processingLatency: LatencyTracker;
  private blockHandlers: Array<(block: ProcessedBlock) => Promise<void>> = [];
  private reorgHandlers: Array<(depth: number, newBlocks: BlockInfo[]) => Promise<void>> = [];
  private isShuttingDown: boolean = false;

  constructor(
    private config: BlockPipelineConfig,
    private rpcManager: RpcManager,
    private eventBus: EventBus,
  ) {
    this.processingLatency = new LatencyTracker(500);
  }

  onBlock(handler: (block: ProcessedBlock) => Promise<void>): void {
    this.blockHandlers.push(handler);
  }

  onReorg(handler: (depth: number, newBlocks: BlockInfo[]) => Promise<void>): void {
    this.reorgHandlers.push(handler);
  }

  async start(): Promise<void> {
    logger.info('Starting block pipeline');

    // Get initial block
    const currentBlock = await this.rpcManager.getBlockNumber();
    this.latestProcessedBlock = currentBlock;
    logger.info(`Starting from block ${currentBlock}`);

    // Start polling
    this.pollInterval = setInterval(() => {
      if (!this.isProcessing && !this.isShuttingDown) {
        this.pollNewBlocks().catch((error) => {
          logger.error('Block polling error', { error: error.message });
        });
      }
    }, this.config.pollIntervalMs);

    // Also subscribe to new blocks via websocket if available
    try {
      await this.rpcManager.watchBlocks(async (block: any) => {
        if (this.isShuttingDown) return;

        const blockInfo = this.extractBlockInfo(block);
        const blockNum = blockInfo.number;

        if (blockNum > this.latestProcessedBlock) {
          await this.processBlock(blockInfo, block);
        }
      });
      logger.info('WebSocket block subscription active');
    } catch (error) {
      logger.warn('WebSocket block subscription failed, falling back to polling only', {
        error: (error as Error).message,
      });
    }
  }

  private async pollNewBlocks(): Promise<void> {
    this.isProcessing = true;

    try {
      const latestOnChain = await this.rpcManager.getBlockNumber();

      if (latestOnChain <= this.latestProcessedBlock) {
        return;
      }

      const lag = Number(latestOnChain - this.latestProcessedBlock);

      if (lag > this.config.maxBlockLag) {
        logger.warn(`Block lag detected: ${lag} blocks behind`, {
          latest: latestOnChain.toString(),
          processed: this.latestProcessedBlock.toString(),
        });

        this.eventBus.emit(
          SystemEvent.STATE_DESYNC,
          { lag, latest: latestOnChain.toString() },
          'BlockPipeline',
        );
      }

      // Process blocks in order
      const startBlock = this.latestProcessedBlock + 1n;
      const endBlock = latestOnChain;
      const blocksToProcess = Math.min(
        Number(endBlock - startBlock + 1n),
        this.config.batchProcessSize,
      );

      for (let i = 0; i < blocksToProcess; i++) {
        const blockNum = startBlock + BigInt(i);
        const block = await this.rpcManager.getBlock(blockNum);
        const blockInfo = this.extractBlockInfo(block);

        // Reorg detection
        if (this.config.reorgDetection) {
          const reorgDetected = await this.detectReorg(blockInfo);
          if (reorgDetected) {
            continue; // Reorg handler will reprocess
          }
        }

        await this.processBlock(blockInfo, block);
      }
    } finally {
      this.isProcessing = false;
    }
  }

  private async detectReorg(block: BlockInfo): Promise<boolean> {
    const expectedParent = this.blockNumberCache.get(
      (block.number - 1n).toString(),
    );

    if (expectedParent && block.parentHash !== expectedParent.toString()) {
      const depth = await this.findReorgDepth(block);
      logger.warn(`Reorg detected at block ${block.number}, depth: ${depth}`);

      this.eventBus.emit(
        SystemEvent.BLOCK_REORG,
        { blockNumber: block.number.toString(), depth },
        'BlockPipeline',
      );

      // Invalidate cached blocks
      for (let i = 0; i < depth; i++) {
        const invalidBlock = block.number - BigInt(i) - 1n;
        this.blockNumberCache.delete(invalidBlock.toString());
      }

      // Reprocess from reorg point
      this.latestProcessedBlock = block.number - BigInt(depth) - 1n;

      // Notify reorg handlers
      for (const handler of this.reorgHandlers) {
        try {
          await handler(depth, [block]);
        } catch (error) {
          logger.error('Reorg handler error', { error: (error as Error).message });
        }
      }

      return true;
    }

    return false;
  }

  private async findReorgDepth(block: BlockInfo): Promise<number> {
    let depth = 1;
    let currentBlock = block;

    while (depth < this.config.reorgDepth) {
      const parentBlock = await this.rpcManager.getBlock(currentBlock.number - 1n);
      const parentInfo = this.extractBlockInfo(parentBlock);

      const cachedHash = this.blockNumberCache.get(parentInfo.number.toString());
      if (cachedHash && parentInfo.hash === cachedHash.toString()) {
        break;
      }

      depth++;
      currentBlock = parentInfo;
    }

    return depth;
  }

  private async processBlock(blockInfo: BlockInfo, rawBlock: any): Promise<void> {
    const startTime = performance.now();

    try {
      // Extract events/logs from block
      const events = rawBlock.transactions || [];

      const processedBlock: ProcessedBlock = {
        ...blockInfo,
        processedAt: Date.now(),
        processingLatencyMs: 0,
        events,
      };

      // Call all block handlers
      for (const handler of this.blockHandlers) {
        try {
          await handler(processedBlock);
        } catch (error) {
          logger.error('Block handler error', {
            blockNumber: blockInfo.number.toString(),
            error: (error as Error).message,
          });
        }
      }

      const latencyMs = performance.now() - startTime;
      processedBlock.processingLatencyMs = latencyMs;
      this.processingLatency.record(latencyMs);

      // Update caches
      this.blockCache.set(blockInfo.hash, blockInfo);
      this.blockNumberCache.set(blockInfo.number.toString(), blockInfo.number);
      this.latestProcessedBlock = blockInfo.number;

      // Emit event
      this.eventBus.emit(
        SystemEvent.BLOCK_NEW,
        {
          blockNumber: blockInfo.number.toString(),
          timestamp: blockInfo.timestamp,
          txCount: blockInfo.transactionCount,
          processingLatencyMs: latencyMs.toFixed(2),
        },
        'BlockPipeline',
      );

      // Prune old cache entries
      if (this.blockCache.size > 1000) {
        const entriesToDelete = this.blockCache.size - 500;
        let deleted = 0;
        for (const [hash] of this.blockCache) {
          if (deleted >= entriesToDelete) break;
          this.blockCache.delete(hash);
          deleted++;
        }
      }
    } catch (error) {
      logger.error('Block processing failed', {
        blockNumber: blockInfo.number.toString(),
        error: (error as Error).message,
      });
    }
  }

  private extractBlockInfo(block: any): BlockInfo {
    return {
      number: BigInt(block.number),
      hash: block.hash,
      parentHash: block.parentHash,
      timestamp: Number(block.timestamp),
      gasLimit: BigInt(block.gasLimit),
      gasUsed: BigInt(block.gasUsed),
      baseFeePerGas: block.baseFeePerGas ? BigInt(block.baseFeePerGas) : undefined,
      transactionCount: block.transactions?.length || 0,
    };
  }

  getLatestBlock(): BlockNumber {
    return this.latestProcessedBlock;
  }

  getStats(): Record<string, unknown> {
    return {
      latestProcessedBlock: this.latestProcessedBlock.toString(),
      isProcessing: this.isProcessing,
      cacheSize: this.blockCache.size,
      processingLatency: this.processingLatency.getStats(),
    };
  }

  async stop(): Promise<void> {
    this.isShuttingDown = true;
    if (this.pollInterval) {
      clearInterval(this.pollInterval);
    }
    logger.info('Block pipeline stopped');
  }
}
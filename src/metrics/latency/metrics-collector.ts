import client from 'prom-client';
import Fastify from 'fastify';
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { SystemEvent } from '../../utils/types';

const logger = createLogger('MetricsCollector');

export class MetricsCollector {
  private registry: client.Registry;
  private server: ReturnType<typeof Fastify> | null = null;

  // Counters
  private blocksProcessed: client.Counter;
  private txnSubmitted: client.Counter;
  private txnConfirmed: client.Counter;
  private txnFailed: client.Counter;
  private txnDropped: client.Counter;
  private executionsStarted: client.Counter;
  private executionsCompleted: client.Counter;
  private rpcErrors: client.Counter;
  private wsReconnections: client.Counter;
  private reorgsDetected: client.Counter;

  // Histograms
  private txnSubmitLatency: client.Histogram;
  private txnConfirmLatency: client.Histogram;
  private blockProcessingLatency: client.Histogram;
  private rpcCallLatency: client.Histogram;
  private executionLatency: client.Histogram;

  // Gauges
  private pendingTxnCount: client.Gauge;
  private activeExecutions: client.Gauge;
  private latestBlockNumber: client.Gauge;
  private blockLag: client.Gauge;
  private wsConnectionCount: client.Gauge;
  private orderbookSpread: client.Gauge;
  private cacheSize: client.Gauge;

  constructor(private eventBus: EventBus) {
    this.registry = new client.Registry();

    // Default metrics
    client.collectDefaultMetrics({ register: this.registry });

    // ---- Counters ----
    this.blocksProcessed = new client.Counter({
      name: 'hyperflow_blocks_processed_total',
      help: 'Total blocks processed',
      registers: [this.registry],
    });

    this.txnSubmitted = new client.Counter({
      name: 'hyperflow_txn_submitted_total',
      help: 'Total transactions submitted',
      registers: [this.registry],
    });

    this.txnConfirmed = new client.Counter({
      name: 'hyperflow_txn_confirmed_total',
      help: 'Total transactions confirmed',
      registers: [this.registry],
    });

    this.txnFailed = new client.Counter({
      name: 'hyperflow_txn_failed_total',
      help: 'Total transactions failed',
      registers: [this.registry],
    });

    this.txnDropped = new client.Counter({
      name: 'hyperflow_txn_dropped_total',
      help: 'Total transactions dropped',
      registers: [this.registry],
    });

    this.executionsStarted = new client.Counter({
      name: 'hyperflow_executions_started_total',
      help: 'Total executions started',
      registers: [this.registry],
    });

    this.executionsCompleted = new client.Counter({
      name: 'hyperflow_executions_completed_total',
      help: 'Total executions completed',
      labelNames: ['status'],
      registers: [this.registry],
    });

    this.rpcErrors = new client.Counter({
      name: 'hyperflow_rpc_errors_total',
      help: 'Total RPC errors',
      labelNames: ['method'],
      registers: [this.registry],
    });

    this.wsReconnections = new client.Counter({
      name: 'hyperflow_ws_reconnections_total',
      help: 'Total WebSocket reconnections',
      registers: [this.registry],
    });

    this.reorgsDetected = new client.Counter({
      name: 'hyperflow_reorgs_detected_total',
      help: 'Total chain reorgs detected',
      registers: [this.registry],
    });

    // ---- Histograms ----
    this.txnSubmitLatency = new client.Histogram({
      name: 'hyperflow_txn_submit_latency_ms',
      help: 'Transaction submission latency in milliseconds',
      buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000],
      registers: [this.registry],
    });

    this.txnConfirmLatency = new client.Histogram({
      name: 'hyperflow_txn_confirm_latency_ms',
      help: 'Transaction confirmation latency in milliseconds',
      buckets: [500, 1000, 2000, 5000, 10000, 20000, 30000, 60000],
      registers: [this.registry],
    });

    this.blockProcessingLatency = new client.Histogram({
      name: 'hyperflow_block_processing_latency_ms',
      help: 'Block processing latency in milliseconds',
      buckets: [1, 5, 10, 25, 50, 100, 250, 500],
      registers: [this.registry],
    });

    this.rpcCallLatency = new client.Histogram({
      name: 'hyperflow_rpc_call_latency_ms',
      help: 'RPC call latency in milliseconds',
      labelNames: ['method'],
      buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500],
      registers: [this.registry],
    });

    this.executionLatency = new client.Histogram({
      name: 'hyperflow_execution_latency_ms',
      help: 'Order execution latency in milliseconds',
      buckets: [10, 50, 100, 250, 500, 1000, 2500, 5000, 10000],
      registers: [this.registry],
    });

    // ---- Gauges ----
    this.pendingTxnCount = new client.Gauge({
      name: 'hyperflow_pending_txn_count',
      help: 'Current pending transaction count',
      registers: [this.registry],
    });

    this.activeExecutions = new client.Gauge({
      name: 'hyperflow_active_executions',
      help: 'Current active executions',
      registers: [this.registry],
    });

    this.latestBlockNumber = new client.Gauge({
      name: 'hyperflow_latest_block_number',
      help: 'Latest processed block number',
      registers: [this.registry],
    });

    this.blockLag = new client.Gauge({
      name: 'hyperflow_block_lag',
      help: 'Current block lag',
      registers: [this.registry],
    });

    this.wsConnectionCount = new client.Gauge({
      name: 'hyperflow_ws_connection_count',
      help: 'Current WebSocket connection count',
      registers: [this.registry],
    });

    this.orderbookSpread = new client.Gauge({
      name: 'hyperflow_orderbook_spread_bps',
      help: 'Current orderbook spread in basis points',
      labelNames: ['asset'],
      registers: [this.registry],
    });

    this.cacheSize = new client.Gauge({
      name: 'hyperflow_cache_size',
      help: 'Current cache size',
      labelNames: ['cache'],
      registers: [this.registry],
    });

    // Wire up event handlers
    this.wireEvents();
  }

  private wireEvents(): void {
    this.eventBus.on(SystemEvent.BLOCK_NEW, (payload) => {
      this.blocksProcessed.inc();
      const data = payload.data as any;
      if (data.blockNumber) {
        this.latestBlockNumber.set(Number(data.blockNumber));
      }
      if (data.processingLatencyMs) {
        this.blockProcessingLatency.observe(parseFloat(data.processingLatencyMs));
      }
    });

    this.eventBus.on(SystemEvent.BLOCK_REORG, () => {
      this.reorgsDetected.inc();
    });

    this.eventBus.on(SystemEvent.TXN_SUBMITTED, (payload) => {
      this.txnSubmitted.inc();
      const data = payload.data as any;
      if (data.submitLatencyMs) {
        this.txnSubmitLatency.observe(parseFloat(data.submitLatencyMs));
      }
    });

    this.eventBus.on(SystemEvent.TXN_CONFIRMED, (payload) => {
      this.txnConfirmed.inc();
      const data = payload.data as any;
      if (data.confirmLatencyMs) {
        this.txnConfirmLatency.observe(data.confirmLatencyMs);
      }
    });

    this.eventBus.on(SystemEvent.TXN_FAILED, () => {
      this.txnFailed.inc();
    });

    this.eventBus.on(SystemEvent.TXN_DROPPED, () => {
      this.txnDropped.inc();
    });

    this.eventBus.on(SystemEvent.EXECUTION_START, () => {
      this.executionsStarted.inc();
    });

    this.eventBus.on(SystemEvent.EXECUTION_COMPLETE, (payload) => {
      const data = payload.data as any;
      this.executionsCompleted.inc({ status: data.status });
      if (data.latencyMs) {
        this.executionLatency.observe(data.latencyMs);
      }
    });

    this.eventBus.on(SystemEvent.RPC_ERROR, (payload) => {
      const data = payload.data as any;
      this.rpcErrors.inc({ method: data.method || 'unknown' });
    });

    this.eventBus.on(SystemEvent.WS_RECONNECTING, () => {
      this.wsReconnections.inc();
    });

    this.eventBus.on(SystemEvent.STATE_DESYNC, (payload) => {
      const data = payload.data as any;
      if (data.lag) {
        this.blockLag.set(data.lag);
      }
    });

    this.eventBus.on(SystemEvent.ORDERBOOK_UPDATE, (payload) => {
      const data = payload.data as any;
      // Spread tracking would go here
    });
  }

  // ============================================
  // Metrics Server
  // ============================================

  async startServer(port: number): Promise<void> {
    this.server = Fastify({ logger: false });

    this.server.get('/metrics', async (_request: any, reply: any) => {
      try {
        const metrics = await this.registry.metrics();
        reply.header('Content-Type', this.registry.contentType);
        return reply.send(metrics);
      } catch (error) {
        return reply.status(500).send('Error collecting metrics');
      }
    });

    this.server.get('/health', async (_request: any, _reply: any) => {
      return {
        status: 'ok',
        timestamp: Date.now(),
        uptime: process.uptime(),
      };
    });

    this.server.get('/stats', async (_request: any, _reply: any) => {
      return {
        events: this.eventBus.getStats(),
        timestamp: Date.now(),
      };
    });

    await this.server.listen({ port, host: '0.0.0.0' });
    logger.info(`Metrics server listening on port ${port}`);
  }

  // Manual metric updates
  updateGauges(data: {
    pendingTxns?: number;
    activeExecutions?: number;
    wsConnections?: number;
    caches?: Record<string, number>;
    spreads?: Record<string, number>;
  }): void {
    if (data.pendingTxns !== undefined) this.pendingTxnCount.set(data.pendingTxns);
    if (data.activeExecutions !== undefined) this.activeExecutions.set(data.activeExecutions);
    if (data.wsConnections !== undefined) this.wsConnectionCount.set(data.wsConnections);

    if (data.caches) {
      for (const [name, size] of Object.entries(data.caches)) {
        this.cacheSize.set({ cache: name }, size);
      }
    }

    if (data.spreads) {
      for (const [asset, spread] of Object.entries(data.spreads)) {
        this.orderbookSpread.set({ asset }, spread);
      }
    }
  }

  async stop(): Promise<void> {
    if (this.server) {
      await this.server.close();
    }
    logger.info('Metrics collector stopped');
  }
}
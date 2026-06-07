import Decimal from 'decimal.js';
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { WebSocketManager } from '../../ingestion/websocket/ws-manager';
import {
  SystemEvent,
  OrderbookSnapshot,
  OrderbookLevel,
  OrderSide,
  MarketState,
  LiquidityAnalysis,
} from '../../utils/types';

const logger = createLogger('OrderbookManager');

interface OrderbookManagerConfig {
  assets: string[];
  depthLevels: number;
  updateThrottleMs: number;
  staleThresholdMs: number;
}

export class OrderbookManager {
  private orderbooks: Map<string, OrderbookSnapshot> = new Map();
  private marketStates: Map<string, MarketState> = new Map();
  private updateCallbacks: Array<(asset: string, snapshot: OrderbookSnapshot) => void> = [];
  private lastUpdateTime: Map<string, number> = new Map();

  constructor(
    private config: OrderbookManagerConfig,
    private wsManager: WebSocketManager,
    private eventBus: EventBus,
  ) {}

  async start(): Promise<void> {
    logger.info('Starting orderbook manager', { assets: this.config.assets });

    // Subscribe to orderbook updates via WebSocket
    for (const asset of this.config.assets) {
      this.subscribeToOrderbook(asset);
    }

    // Setup message handler
    this.wsManager.onMessage('l2Book', (data: any) => {
      this.handleOrderbookUpdate(data);
    });

    // Also handle Hyperliquid-specific format
    this.wsManager.onMessage('allMids', (data: any) => {
      this.handleMidPriceUpdate(data);
    });
  }

  private subscribeToOrderbook(asset: string): void {
    this.wsManager.subscribe(`l2Book:${asset}`, {
      method: 'subscribe',
      subscription: {
        type: 'l2Book',
        coin: asset,
      },
    });

    logger.debug(`Subscribed to orderbook: ${asset}`);
  }

  private handleOrderbookUpdate(data: any): void {
    try {
      const asset = data.coin || data.asset;
      if (!asset) return;

      const now = Date.now();
      const lastUpdate = this.lastUpdateTime.get(asset) || 0;

      // Throttle updates
      if (now - lastUpdate < this.config.updateThrottleMs) {
        return;
      }

      const snapshot: OrderbookSnapshot = {
        asset,
        timestamp: now,
        bids: this.parseLevels(data.levels?.[0] || data.bids || []),
        asks: this.parseLevels(data.levels?.[1] || data.asks || []),
        sequence: data.sequence || data.time || now,
      };

      this.orderbooks.set(asset, snapshot);
      this.lastUpdateTime.set(asset, now);

      // Update market state
      this.updateMarketState(asset, snapshot);

      // Notify callbacks
      for (const callback of this.updateCallbacks) {
        try {
          callback(asset, snapshot);
        } catch (error) {
          logger.error('Orderbook callback error', { error: (error as Error).message });
        }
      }

      this.eventBus.emit(
        SystemEvent.ORDERBOOK_UPDATE,
        {
          asset,
          bidLevels: snapshot.bids.length,
          askLevels: snapshot.asks.length,
          bestBid: snapshot.bids[0]?.price.toString(),
          bestAsk: snapshot.asks[0]?.price.toString(),
        },
        'OrderbookManager',
      );
    } catch (error) {
      logger.error('Failed to handle orderbook update', {
        error: (error as Error).message,
      });
    }
  }

  private handleMidPriceUpdate(data: any): void {
    if (!data.mids) return;

    for (const [asset, mid] of Object.entries(data.mids)) {
      const marketState = this.marketStates.get(asset);
      if (marketState) {
        marketState.midPrice = new Decimal(mid as string);
        marketState.lastUpdated = Date.now();
      }
    }
  }

  private parseLevels(raw: any[]): OrderbookLevel[] {
    return raw
      .map((level: any) => ({
        price: new Decimal(level.px || level.price || level[0]),
        size: new Decimal(level.sz || level.size || level[1]),
        orders: level.n || level.orders || 1,
      }))
      .slice(0, this.config.depthLevels);
  }

  private updateMarketState(asset: string, snapshot: OrderbookSnapshot): void {
    const bestBid = snapshot.bids[0]?.price || new Decimal(0);
    const bestAsk = snapshot.asks[0]?.price || new Decimal(0);
    const midPrice = bestBid.add(bestAsk).div(2);
    const spread = bestAsk.sub(bestBid);
    const spreadBps = midPrice.gt(0)
      ? spread.div(midPrice).mul(10000).toNumber()
      : 0;

    const existing = this.marketStates.get(asset);

    this.marketStates.set(asset, {
      asset,
      midPrice,
      bestBid,
      bestAsk,
      spread,
      spreadBps,
      volume24h: existing?.volume24h || new Decimal(0),
      lastTradePrice: existing?.lastTradePrice || midPrice,
      lastTradeTimestamp: existing?.lastTradeTimestamp || Date.now(),
      lastUpdated: Date.now(),
    });
  }

  // ============================================
  // Liquidity Analysis
  // ============================================

  analyzeLiquidity(asset: string): LiquidityAnalysis | null {
    const snapshot = this.orderbooks.get(asset);
    if (!snapshot) return null;

    const marketState = this.marketStates.get(asset);
    if (!marketState) return null;

    const midPrice = marketState.midPrice;

    // Calculate depth at various basis point levels
    const bpsLevels = [10, 25, 50, 100, 200, 500];

    const bidDepthAtBps = new Map<number, Decimal>();
    const askDepthAtBps = new Map<number, Decimal>();

    for (const bps of bpsLevels) {
      const threshold = midPrice.mul(bps).div(10000);

      let bidDepth = new Decimal(0);
      for (const level of snapshot.bids) {
        if (midPrice.sub(level.price).lte(threshold)) {
          bidDepth = bidDepth.add(level.size.mul(level.price));
        }
      }
      bidDepthAtBps.set(bps, bidDepth);

      let askDepth = new Decimal(0);
      for (const level of snapshot.asks) {
        if (level.price.sub(midPrice).lte(threshold)) {
          askDepth = askDepth.add(level.size.mul(level.price));
        }
      }
      askDepthAtBps.set(bps, askDepth);
    }

    const totalBidLiquidity = snapshot.bids.reduce(
      (sum, level) => sum.add(level.size.mul(level.price)),
      new Decimal(0),
    );

    const totalAskLiquidity = snapshot.asks.reduce(
      (sum, level) => sum.add(level.size.mul(level.price)),
      new Decimal(0),
    );

    return {
      asset,
      totalBidLiquidity,
      totalAskLiquidity,
      bidDepthAtBps,
      askDepthAtBps,
      estimatedSlippage: (size: Decimal, side: OrderSide): number => {
        return this.estimateSlippage(asset, size, side);
      },
    };
  }

  estimateSlippage(asset: string, size: Decimal, side: OrderSide): number {
    const snapshot = this.orderbooks.get(asset);
    const marketState = this.marketStates.get(asset);

    if (!snapshot || !marketState) return Infinity;

    const levels = side === OrderSide.BUY ? snapshot.asks : snapshot.bids;
    let remainingSize = size;
    let totalCost = new Decimal(0);

    for (const level of levels) {
      if (remainingSize.lte(0)) break;

      const fillSize = Decimal.min(remainingSize, level.size);
      totalCost = totalCost.add(fillSize.mul(level.price));
      remainingSize = remainingSize.sub(fillSize);
    }

    if (remainingSize.gt(0)) {
      return Infinity; // Not enough liquidity
    }

    const avgPrice = totalCost.div(size);
    const midPrice = marketState.midPrice;

    const slippage = side === OrderSide.BUY
      ? avgPrice.sub(midPrice).div(midPrice)
      : midPrice.sub(avgPrice).div(midPrice);

    return slippage.mul(10000).toNumber(); // Return in basis points
  }

  // ============================================
  // Accessors
  // ============================================

  onUpdate(callback: (asset: string, snapshot: OrderbookSnapshot) => void): void {
    this.updateCallbacks.push(callback);
  }

  getOrderbook(asset: string): OrderbookSnapshot | undefined {
    return this.orderbooks.get(asset);
  }

  getMarketState(asset: string): MarketState | undefined {
    return this.marketStates.get(asset);
  }

  getAllMarketStates(): Map<string, MarketState> {
    return new Map(this.marketStates);
  }

  isStale(asset: string): boolean {
    const lastUpdate = this.lastUpdateTime.get(asset);
    if (!lastUpdate) return true;
    return Date.now() - lastUpdate > this.config.staleThresholdMs;
  }

  getStats(): Record<string, unknown> {
    const assetStats: Record<string, unknown> = {};

    for (const asset of this.config.assets) {
      const snapshot = this.orderbooks.get(asset);
      const state = this.marketStates.get(asset);

      assetStats[asset] = {
        hasOrderbook: !!snapshot,
        bidLevels: snapshot?.bids.length || 0,
        askLevels: snapshot?.asks.length || 0,
        midPrice: state?.midPrice.toString(),
        spreadBps: state?.spreadBps.toFixed(2),
        isStale: this.isStale(asset),
        lastUpdate: this.lastUpdateTime.get(asset),
      };
    }

    return {
      assets: assetStats,
      totalAssets: this.orderbooks.size,
    };
  }

  async stop(): Promise<void> {
    this.updateCallbacks = [];
    logger.info('Orderbook manager stopped');
  }
}
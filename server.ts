import Fastify from 'fastify';
import websocketPlugin from 'fastify-websocket';
import { v4 as uuid } from 'uuid';
type OrderType = 'market'; 
interface ExecuteOrderBody {
  tokenIn: string;
  tokenOut: string;
  amount: number;
  slippage?: number;
  type?: OrderType;
}

type OrderStatus =
  | 'pending'
  | 'routing'
  | 'building'
  | 'submitted'
  | 'confirmed'
  | 'failed';

interface OrderStatusEvent {
  orderId: string;
  status: OrderStatus;
  dex?: 'raydium' | 'meteora';
  price?: number;
  txHash?: string;
  error?: string;
  at: string; 
}

const socketsByOrder: Map<string, Set<WebSocket>> = new Map();
const activeOrders: Set<string> = new Set();

const sleep = (ms: number) => new Promise((res) => setTimeout(res, ms));
const nowISO = () => new Date().toISOString();
const mockTx = () => '0x' + Math.random().toString(16).slice(2).padEnd(32, '0');

class MockDexRouter {
  basePrice: number;
  constructor(basePrice = 1) { this.basePrice = basePrice; }

  async getRaydiumQuote(_in: string, _out: string, _amount: number) {
    await sleep(200 + Math.random() * 200);
    return { price: this.basePrice * (0.98 + Math.random() * 0.04), fee: 0.003 };
  }
  async getMeteoraQuote(_in: string, _out: string, _amount: number) {
    await sleep(200 + Math.random() * 200);
    return { price: this.basePrice * (0.97 + Math.random() * 0.05), fee: 0.0025 };
  }
  async executeSwap(dex: 'raydium' | 'meteora') {
    await sleep(1500 + Math.random() * 800);
    return { txHash: mockTx(), venue: dex };
  }
}

const router = new MockDexRouter(1);

const app = Fastify({ logger: true });
app.register(websocketPlugin);

app.get('/api/orders/:orderId/ws', { websocket: true }, (conn, req) => {
  const { orderId } = (req.params as any) || {};
  if (!orderId) return conn.socket.close();

  const set = socketsByOrder.get(orderId) ?? new Set<WebSocket>();
  set.add(conn.socket as unknown as WebSocket);
  socketsByOrder.set(orderId, set);

  conn.socket.on('close', () => {
    const s = socketsByOrder.get(orderId);
    if (s) { s.delete(conn.socket as unknown as WebSocket); if (!s.size) socketsByOrder.delete(orderId); }
  });
});

function emit(orderId: string, event: Omit<OrderStatusEvent, 'at'>) {
  const payload: OrderStatusEvent = { ...event, orderId, at: nowISO() } as OrderStatusEvent;
  const sockets = socketsByOrder.get(orderId);
  if (!sockets) return;
  const text = JSON.stringify(payload);
  sockets.forEach((ws: any) => ws.send(text));
}
async function processOrder(orderId: string, body: ExecuteOrderBody) {
  try {
    activeOrders.add(orderId);
    emit(orderId, { status: 'pending' });

    emit(orderId, { status: 'routing' });
    const [ray, met] = await Promise.all([
      router.getRaydiumQuote(body.tokenIn, body.tokenOut, body.amount),
      router.getMeteoraQuote(body.tokenIn, body.tokenOut, body.amount)
    ]);

    const rayPrice = ray.price * (1 - ray.fee);
    const metPrice = met.price * (1 - met.fee);
    const bestDex = rayPrice >= metPrice ? 'raydium' : 'meteora';
    const bestPrice = Math.max(rayPrice, metPrice);

    emit(orderId, { status: 'building', dex: bestDex, price: Number(bestPrice.toFixed(8)) });
    await sleep(300); 

    emit(orderId, { status: 'submitted', dex: bestDex });
    const exec = await router.executeSwap(bestDex);

    emit(orderId, { status: 'confirmed', dex: bestDex, price: Number(bestPrice.toFixed(8)), txHash: exec.txHash });
  } catch (e: any) {
    emit(orderId, { status: 'failed', error: String(e?.message || e) });
  } finally {
    activeOrders.delete(orderId);
  }
}
app.post<{ Body: ExecuteOrderBody }>('/api/orders/execute', async (req, reply) => {
  const { tokenIn, tokenOut, amount, slippage } = req.body || ({} as any);
  if (!tokenIn || !tokenOut || !amount || amount <= 0) {
    return reply.code(400).send({ error: 'Invalid order: tokenIn, tokenOut, amount > 0 required' });
  }
  const orderId = uuid();
  setImmediate(() => processOrder(orderId, { tokenIn, tokenOut, amount, slippage, type: 'market' }));
  const wsUrl = `/api/orders/${orderId}/ws`;
  return reply.code(202).send({ orderId, wsUrl });
});

const PORT = Number(process.env.PORT || 3000);
app.listen({ port: PORT, host: '0.0.0.0' }).then(() => {
  app.log.info(`Mock Order Engine running on http://localhost:${PORT}`);
});


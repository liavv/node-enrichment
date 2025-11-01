import amqp from 'amqplib';


let connection; // shared
let channel;


const sleep = (ms) => new Promise((res) => setTimeout(res, ms));


export async function connectRabbit({
host,
port,
username,
password,
vhost = '/',
exchange = 'events',
exchangeType = 'topic'
}) {
const url = `amqp://${encodeURIComponent(username)}:${encodeURIComponent(password)}@${host}:${port}${vhost ? `/${encodeURIComponent(vhost.replace(/^\//,''))}` : ''}`;


let attempts = 0;
// Basic retry with backoff
while (!connection) {
try {
connection = await amqp.connect(url);
connection.on('close', () => { connection = undefined; channel = undefined; });
connection.on('error', () => { /* handled by close */ });
channel = await connection.createChannel();
await channel.assertExchange(exchange, exchangeType, { durable: true });
break;
} catch (err) {
attempts++;
const backoff = Math.min(30000, 1000 * attempts);
console.error(`[rabbit] connect attempt ${attempts} failed:`, err.message);
await sleep(backoff);
}
}


return { connection, channel };
}


export async function publish({ exchange, routingKey, payload, headers = {} }) {
if (!channel) throw new Error('Channel not initialized');
const content = Buffer.from(JSON.stringify(payload));
const ok = channel.publish(exchange, routingKey, content, {
contentType: 'application/json',
persistent: true,
headers
});
if (!ok) {
// backpressure — wait for drain
await new Promise((res) => channel.once('drain', res));
}
}


export async function rabbitHealth({ exchange }) {
try {
if (!connection || !channel) return { ok: false, reason: 'not_connected' };
// Lightweight check: declare (idempotent) a transient queue, bind & unbind
const q = await channel.assertQueue('', { exclusive: true, durable: false, autoDelete: true });
await channel.bindQueue(q.queue, exchange, 'healthcheck');
await channel.unbindQueue(q.queue, exchange, 'healthcheck');
return { ok: true };
} catch (e) {
return { ok: false, reason: e.message };
}
}
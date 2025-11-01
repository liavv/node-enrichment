import 'dotenv/config';
import express from 'express';
import { connectRabbit, publish } from './rabbit.js';
import { healthRouter } from './health.js';


const env = process.env;
const app = express();
app.use(express.json());
app.use('/_internal', healthRouter(env));


// Connect to RabbitMQ on boot
const rabbitCfg = {
    host: env.RABBITMQ_HOST || 'localhost',
    port: Number(env.RABBITMQ_PORT || 5672),
    username: env.RABBITMQ_USER || 'guest',
    password: env.RABBITMQ_PASS || 'guest',
    vhost: env.RABBITMQ_VHOST || '/',
    exchange: env.RABBITMQ_EXCHANGE || 'events',
    exchangeType: env.RABBITMQ_EXCHANGE_TYPE || 'topic'
};


await connectRabbit(rabbitCfg);


// POST /publish
// Body: { routingKey?: string, message: any, headers?: Record<string,string> }
app.post('/publish', async (req, res) => {
    try {
        const routingKey = req.body.routingKey || process.env.RABBITMQ_PUBLISH_ROUTING_KEY || 'demo.created';
        const message = req.body.message ?? { ts: Date.now(), note: 'hello from publisher-service' };
        const headers = req.body.headers || {};


        await publish({
            exchange: process.env.RABBITMQ_EXCHANGE || 'events',
            routingKey,
            payload: message,
            headers
        });


        res.status(202).json({ status: 'accepted', routingKey });
    } catch (e) {
        console.error('[publish] error:', e);
        res.status(500).json({ error: e.message }); 
    }
});


// graceful shutdown
const server = app.listen(env.PORT || 8080, () => {
    console.log(`publisher-service on :${env.PORT || 8080}`);
});


process.on('SIGTERM', () => server.close(() => process.exit(0)));
process.on('SIGINT', () => server.close(() => process.exit(0)));
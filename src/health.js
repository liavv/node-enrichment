import express from 'express';
import { rabbitHealth } from './rabbit.js';


export function healthRouter(env) {
const router = express.Router();


router.get('/healthz', async (req, res) => {
    const rabbit = await rabbitHealth({ exchange: env.RABBITMQ_EXCHANGE });
    const status = rabbit.ok ? 200 : 503;
    res.status(status).json({
        status: rabbit.ok ? 'ok' : 'degraded',
        checks: { rabbit }
    });
});


router.get('/readyz', (_req, res) => {
    // Ready when ENV is sane (extend as needed)
    const required = ['RABBITMQ_EXCHANGE'];
    const missing = required.filter((k) => !env[k]);
    if (missing.length) return res.status(503).json({ status: 'missing_env', missing });
    res.json({ status: 'ready' });
});


return router;
}
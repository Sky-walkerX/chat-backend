import {createClient} from 'redis';

const redisclient = createClient({
  url: process.env.REDIS_URL,
});

redisclient.on('error', (err) => console.log('Redis Client Error', err));

await redisclient.connect();

export default redisclient;
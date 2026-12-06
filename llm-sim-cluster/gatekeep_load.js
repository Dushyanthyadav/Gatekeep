import http from 'k6/http';
import { check } from 'k6';

export const options = {
  stages: [
    { duration: '10s', target: 15 },   // Baseline healthy traffic
    { duration: '25s', target: 400 },  // Heavy spike to saturate 70B & trigger load shedding
    { duration: '10s', target: 0 },    // Drain phase (verify active requests return to 0)
  ],
};

export default function () {
  // 60% heavy llama-70b, 40% fast llama-8b
  const model = Math.random() < 0.6 ? 'llama-70b' : 'llama-8b';
  // 75% SSE streaming, 25% standard HTTP JSON
  const isStream = Math.random() < 0.75;

  const payload = JSON.stringify({
    model: model,
    messages: [{ role: 'user', content: 'Explain load shedding in distributed AI systems.' }],
    max_tokens: 48,
    stream: isStream,
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
    timeout: '15s',
  };

  const res = http.post('http://localhost:5000/v1/chat/completions', payload, params);

  check(res, {
    'completed (200) or cleanly shed (429/503)': (r) =>
      r.status === 200 || r.status === 429 || r.status === 503,
    'no unhandled gateway errors (500/502/504)': (r) =>
      r.status !== 500 && r.status !== 502 && r.status !== 504,
  });
}
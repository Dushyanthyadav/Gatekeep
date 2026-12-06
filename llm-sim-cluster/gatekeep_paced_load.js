import http from 'k6/http';
import { check, sleep } from 'k6';

// Tell k6 that 503 (intentional load shedding) is an expected response
http.setResponseCallback(http.expectedStatuses(200, 429, 503));

export const options = {
  stages: [
    { duration: '10s', target: 20 },  // Healthy load (0% shedding)
    { duration: '20s', target: 80 },  // Moderate overload (proportional shedding)
    { duration: '10s', target: 0 },   // Drain to 0
  ],
};

export default function () {
  const model = Math.random() < 0.5 ? 'llama-70b' : 'llama-8b';
  const res = http.post(
    'http://localhost:5000/v1/chat/completions',
    JSON.stringify({
      model,
      messages: [{ role: 'user', content: 'Explain load shedding.' }],
      max_tokens: 32,
      stream: true,
    }),
    { headers: { 'Content-Type': 'application/json' }, timeout: '15s' }
  );

  check(res, {
    'status is 200 or 503': (r) => r.status === 200 || r.status === 503,
  });

  sleep(0.5);
}
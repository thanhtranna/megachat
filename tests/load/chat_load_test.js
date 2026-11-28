// k6 Load Test — MegaChat 500K RPS Simulation
// Run: k6 run --vus 1000 --duration 5m tests/load/chat_load_test.js
// For full scale: k6 run --vus 50000 --duration 30m tests/load/chat_load_test.js

import { WebSocket } from "k6/websockets";
import { check, sleep } from "k6";
import { setTimeout } from "k6/timers";
import { textSummary } from "https://jslib.k6.io/k6-summary/0.0.2/index.js";
import { Rate, Trend } from "k6/metrics";
import {
  randomString,
  randomIntBetween,
} from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

// Custom metrics — built-in ws_* metrics cover connections, sessions, and
// message counts; we add only what the built-ins don't provide.
const messageLatency = new Trend("message_latency", true);
const errorRate = new Rate("error_rate");

// Configuration
const BASE_URL = __ENV.BASE_URL || "ws://localhost:8080";
const JWT_TOKEN = __ENV.JWT_TOKEN || "";

export const options = {
  scenarios: {
    // Scenario 1: Sustained WebSocket connections with messaging
    sustained_chat: {
      executor: "ramping-vus",
      startVUs: 0,
      stages: [
        { duration: "1m", target: 500 }, // Ramp up
        { duration: "5m", target: 1000 }, // Sustained load
        { duration: "2m", target: 2000 }, // Spike
        { duration: "5m", target: 1000 }, // Back to normal
        { duration: "1m", target: 0 }, // Ramp down
      ],
      gracefulStop: "30s",
    },
    // Scenario 2: Connection burst (simulates server restart reconnect storm)
    reconnect_storm: {
      executor: "per-vu-iterations",
      vus: 200,
      iterations: 5,
      startTime: "3m",
      maxDuration: "2m",
    },
  },
  thresholds: {
    ws_connecting: ["p(95)<500"], // 95% connect under 500ms
    ws_session_duration: ["p(95)<40000"], // 95% sessions complete within 40s
    message_latency: ["p(99)<100"], // 99% delivery under 100ms
    error_rate: ["rate<0.01"], // Less than 1% errors
    ws_msgs_sent: ["count>10000"], // Minimum throughput
  },
};

// Provision rooms and memberships before running the workload.
const ROOMS = (__ENV.ROOM_IDS || "").split(",").map((id) => id.trim()).filter(Boolean);
if (!JWT_TOKEN || !ROOMS.length) {
  throw new Error("Set JWT_TOKEN to an access token and ROOM_IDS to rooms that user belongs to");
}

export default function () {
  const userId = `user-${__VU}-${randomString(6)}`;
  const room = ROOMS[randomIntBetween(0, ROOMS.length - 1)];

  const url = `${BASE_URL}/ws?token=${JWT_TOKEN}`;
  const socket = new WebSocket(url);

  socket.onopen = () => {
    socket.send(
      JSON.stringify({ type: "join_room", payload: { room_id: room } }),
    );

    // Typing indicators
    setTimeout(() => {
      socket.send(
        JSON.stringify({
          type: "typing",
          payload: { room_id: room, active: true },
        }),
      );
    }, 1000);
    setTimeout(() => {
      socket.send(
        JSON.stringify({
          type: "typing",
          payload: { room_id: room, active: false },
        }),
      );
    }, 3000);

    // Send messages at realistic intervals over ~30s
    const messageInterval = randomIntBetween(2000, 10000);
    const totalMessages = Math.floor(30000 / messageInterval);
    for (let i = 0; i < totalMessages; i++) {
      setTimeout(
        () => {
          socket.send(
            JSON.stringify({
              type: "send_message",
              payload: {
                room_id: room,
                content: `Load test message ${i} from ${userId} at ${Date.now()}`,
                type: "text",
              },
            }),
          );
        },
        messageInterval * (i + 1),
      );
    }

    // Leave and close after 35s
    setTimeout(() => {
      socket.send(
        JSON.stringify({ type: "leave_room", payload: { room_id: room } }),
      );
      socket.close();
    }, 35000);
  };

  socket.onmessage = (e) => {
    // Handle batched frames (newline-separated messages from the server write pump)
    const lines = e.data.split("\n");
    for (const line of lines) {
      if (!line.trim()) continue;
      try {
        const msg = JSON.parse(line);
        if (msg.type === "message" && msg.payload?.timestamp_ms) {
          messageLatency.add(Date.now() - msg.payload.timestamp_ms);
        } else if (msg.type === "error") {
          errorRate.add(1);
        }
      } catch (_) {}
    }
  };

  socket.onerror = () => {
    errorRate.add(1);
  };

  check(socket, {
    "WebSocket connected": (s) => s.readyState === WebSocket.OPEN,
  });

  // Hold the VU alive until the socket closes (35s + server round-trips).
  sleep(38);
}

// Summary output
export function handleSummary(data) {
  return {
    stdout: textSummary(data, { indent: " ", enableColors: true }),
    "tests/load/results.json": JSON.stringify(data, null, 2),
  };
}

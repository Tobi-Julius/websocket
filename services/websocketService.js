import { AppState } from "react-native";
import NetInfo from "@react-native-community/netinfo";

const createEmitter = () => {
  const listeners = {};
  return {
    on: (evt, cb) => {
      listeners[evt] = listeners[evt] || new Set();
      listeners[evt].add(cb);
      return () => listeners[evt]?.delete(cb);
    },
    emit: (evt, payload) => {
      (listeners[evt] || []).forEach((cb) => {
        try {
          cb(payload);
        } catch (e) {
          console.warn("emitter cb error", e);
        }
      });
    },
  };
};

const createWebSocketService = () => {
  const emitter = createEmitter();

  let socket = null;
  let isConnected = false;
  let reconnectAttempts = 0;
  const maxReconnectAttempts = 8;
  let reconnectTimer = null;
  let heartbeatTimer = null;
  const HEARTBEAT_INTERVAL = 15000;
  const HEARTBEAT_TIMEOUT = 5000;

  const outboxQueue = [];
  const pendingMap = new Map();
  const seenMessageIds = new Set();
  const DEFAULT_WS_URL = "wss://api.myapp.com/chat";

  let wsUrl = DEFAULT_WS_URL;
  let getAuthToken = null;

  const now = () => new Date().toISOString();
  const genTempId = () =>
    `t_${Date.now()}_${Math.floor(Math.random() * 10000)}`;

  const ensureHeartbeat = () => {
    clearTimeout(heartbeatTimer);
    if (socket && socket.readyState === WebSocket.OPEN) {
      try {
        socket.send(JSON.stringify({ type: "ping", ts: now() }));
      } catch (e) {}
      heartbeatTimer = setTimeout(() => {
        console.warn("Heartbeat timeout, closing socket to trigger reconnect");
        try {
          socket.close();
        } catch (e) {}
      }, HEARTBEAT_TIMEOUT);
    }
  };

  const clearHeartbeat = () => clearTimeout(heartbeatTimer);

  const flushOutbox = () => {
    if (!socket || socket.readyState !== WebSocket.OPEN) return;
    while (outboxQueue.length) {
      const item = outboxQueue.shift();
      _sendRaw(item);
    }
  };

  const _sendRaw = (payload) => {
    try {
      socket.send(JSON.stringify(payload));
    } catch (e) {
      console.warn("send failed, requeueing", e);
      outboxQueue.unshift(payload);
    }
  };

  const connect = async () => {
    if (
      socket &&
      (socket.readyState === WebSocket.OPEN ||
        socket.readyState === WebSocket.CONNECTING)
    )
      return;

    let url = wsUrl;
    try {
      if (typeof getAuthToken === "function") {
        const token = await getAuthToken();
        if (token) {
          const sep = url.includes("?") ? "&" : "?";
          url = `${url}${sep}token=${encodeURIComponent(token)}`;
        }
      }
    } catch (e) {
      console.warn("error getting token", e);
    }

    console.log("WS connecting ->", url);
    socket = new WebSocket(url);

    socket.onopen = () => {
      console.log("WS open");
      isConnected = true;
      reconnectAttempts = 0;
      emitter.emit("connect");

      flushOutbox();

      ensureHeartbeat();

      clearTimeout(heartbeatTimer);
      heartbeatTimer = setTimeout(function tick() {
        ensureHeartbeat();
        heartbeatTimer = setTimeout(tick, HEARTBEAT_INTERVAL);
      }, HEARTBEAT_INTERVAL);
    };

    socket.onmessage = (e) => {
      try {
        clearHeartbeat();
      } catch (err) {}
      let parsed;
      try {
        parsed = JSON.parse(e.data);
      } catch (err) {
        console.warn("Invalid WS message", e.data);
        return;
      }

      if (parsed.type === "pong") {
        clearHeartbeat();
        return;
      }

      if (parsed.type === "ack") {
        const { tempId, id, status } = parsed;
        if (tempId && pendingMap.has(tempId)) {
          const { resolve, timeout } = pendingMap.get(tempId);
          clearTimeout(timeout);
          pendingMap.delete(tempId);
          resolve({ id, status, payload: parsed });
        }
        return;
      }

      if (parsed.type === "message") {
        if (parsed.id && seenMessageIds.has(parsed.id)) return;
        if (parsed.id) seenMessageIds.add(parsed.id);
        emitter.emit("message", parsed);
        return;
      }

      if (parsed.type === "delivered" || parsed.type === "read") {
        emitter.emit(parsed.type, parsed);
        return;
      }

      if (parsed.type === "typing") {
        emitter.emit("typing", parsed);
        return;
      }


      emitter.emit(parsed.type || "raw", parsed);
    };

    socket.onerror = (e) => {
      console.warn("WS error", e.message || e);
      emitter.emit("error", e);
    };

    socket.onclose = (e) => {
      console.warn("WS closed", e.code, e.reason);
      isConnected = false;
      clearHeartbeat();
      socket = null;
      emitter.emit("disconnect", e);
      pendingMap.forEach(({ reject, timeout }, tempId) => {
        clearTimeout(timeout);
        reject(new Error("socket closed before ack"));
        pendingMap.delete(tempId);
      });

      if (reconnectAttempts < maxReconnectAttempts) {
        const delay = Math.min(1000 * 2 ** reconnectAttempts, 30000);
        reconnectAttempts++;
        reconnectTimer = setTimeout(() => {
          connect();
        }, delay);
      } else {
        emitter.emit("reconnect_failed", { attempts: reconnectAttempts });
      }
    };
  }; 

  const disconnect = () => {
    clearTimeout(reconnectTimer);
    clearHeartbeat();
    if (socket) {
      try {
        socket.close();
      } catch (e) {}
      socket = null;
    }
    isConnected = false;
    emitter.emit("disconnect_manual");
  };

  /**
   * sendMessage - optimistic send
   * @param {{type: string, content: any, [meta]: any}} message
   * @param {number} [ackTimeout] ms to wait for ack, default 10s
   * @returns {Promise<{id?: string, status?: string, payload?: any, tempId: string}>}
   */
  const sendMessage = (message, ackTimeout = 10000) => {
    const tempId = genTempId();
    const envelope = {
      ...message,
      tempId,
      ts: now(),
    };

    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        if (pendingMap.has(tempId)) {
          pendingMap.delete(tempId);
          reject(new Error("ack timeout"));
        }
      }, ackTimeout);

      pendingMap.set(tempId, {
        resolve: (r) => resolve({ ...r, tempId }),
        reject,
        timeout,
      });

      // send or queue
      if (socket && socket.readyState === WebSocket.OPEN) {
        _sendRaw({ ...envelope, type: "message" });
      } else {
        outboxQueue.push({ ...envelope, type: "message" });
      }
    });
  };

  const sendTyping = (roomId, isTyping = true) => {
    const payload = { type: "typing", roomId, isTyping, ts: now() };
    if (socket && socket.readyState === WebSocket.OPEN) {
      _sendRaw(payload);
    } else {
    }
  };

  const sendDeliveryReceipt = (messageId) => {
    const payload = { type: "delivered", id: messageId, ts: now() };
    if (socket && socket.readyState === WebSocket.OPEN) {
      _sendRaw(payload);
    } else {
      outboxQueue.push(payload);
    }
  };

  const setUrl = (url) => {
    wsUrl = url;
  };
  const setTokenProvider = (fn) => {
    getAuthToken = fn;
  };


  let netUnsub = null;
  let appStateSub = null;

  const startAutoReconnect = () => {
    if (!netUnsub) {
      netUnsub = NetInfo.addEventListener((state) => {
        if (state.isConnected) connect();
        else disconnect();
      });
    }
    if (!appStateSub) {
      appStateSub = AppState.addEventListener("change", (next) => {
        if (next === "active") connect();
        else if (next === "background" || next === "inactive") disconnect();
      });
    }
  };

  const stopAutoReconnect = () => {
    if (netUnsub) {
      netUnsub();
      netUnsub = null;
    }
    if (appStateSub) {
      appStateSub.remove();
      appStateSub = null;
    }
  };

  const cleanup = () => {
    stopAutoReconnect();
    disconnect();
    seenMessageIds.clear();
    outboxQueue.length = 0;
    pendingMap.clear();
  };

  return {
    // lifecycle
    connect,
    disconnect,
    startAutoReconnect,
    stopAutoReconnect,
    cleanup,
    // configuration
    setUrl,
    setTokenProvider,
    // senders
    sendMessage,
    sendTyping,
    sendDeliveryReceipt,
    // event API
    on: emitter.on,
    emit: emitter.emit,
    // state read
    isConnected: () => !!isConnected,
    // helpful internals for debugging/testing
    __internal: {
      outboxQueue,
      pendingMap,
      reconnectAttempts: () => reconnectAttempts,
    },
  };
};

const WebSocketService = createWebSocketService();
export default WebSocketService;


import { useEffect, useRef, useState, useCallback } from 'react';
import websocketService from '../services/websocketService';

export const useChat = ({ roomId, initialMessages = [] } = {}) => {
  const [messages, setMessages] = useState(initialMessages);
  const typingRef = useRef({});
  const mounted = useRef(true);

  useEffect(() => () => { mounted.current = false; }, []);


  useEffect(() => {
    websocketService.startAutoReconnect();
    websocketService.connect();

    const offMessage = websocketService.on('message', (msg) => {
      const clientMsg = {
        id: msg.id,
        tempId: msg.tempId,
        content: msg.content,
        senderId: msg.senderId,
        ts: msg.ts || new Date().toISOString(),
        status: 'sent',
      };
      setMessages(prev => {
        if (clientMsg.id && prev.some(m => m.id === clientMsg.id)) return prev;
        if (clientMsg.tempId && prev.some(m => m.tempId === clientMsg.tempId)) {
          return prev.map(m => (m.tempId === clientMsg.tempId ? { ...m, ...clientMsg } : m));
        }
        return [...prev, clientMsg];
      });
    });

    const offAck = websocketService.on('ack', (ack) => {
      const { tempId, id, status } = ack;
      if (!tempId) return;
      setMessages(prev => prev.map(m => (m.tempId === tempId ? { ...m, id: id || m.id, status: status === 'ok' ? 'sent' : 'failed' } : m)));
    });

    const offDelivered = websocketService.on('delivered', (d) => {
      setMessages(prev => prev.map(m => (m.id === d.id ? { ...m, status: 'delivered' } : m)));
    });

    const offRead = websocketService.on('read', (d) => {
      setMessages(prev => prev.map(m => (m.id === d.id ? { ...m, status: 'read' } : m)));
    });

    const offTyping = websocketService.on('typing', (t) => {
      if (t.roomId !== roomId) return;
      typingRef.current[t.userId] = t.isTyping;
      const typingUsers = Object.entries(typingRef.current).filter(([, v]) => v).map(([k]) => k);
      websocketService.emit('typing_local', { roomId, users: typingUsers });
    });

    return () => {
      offMessage();
      offAck();
      offDelivered();
      offRead();
      offTyping();
      websocketService.stopAutoReconnect();
    };
  }, [roomId]);


  const send = useCallback(async (content, meta = {}) => {
    const tempId = `local_${Date.now()}_${Math.floor(Math.random() * 1000)}`;
    const optimistic = {
      tempId,
      content,
      senderId: meta.senderId || 'me',
      ts: new Date().toISOString(),
      status: 'pending',
    };
    setMessages(prev => [...prev, optimistic]);


    try {
      setMessages(prev => prev.map(m => (m.tempId === tempId ? { ...m, status: 'sending' } : m)));
      const result = await websocketService.sendMessage({
        content,
        senderId: optimistic.senderId,
        roomId,
        meta,
      }, 10000);

      setMessages(prev => prev.map(m => {
        if (m.tempId === tempId) {
          return {
            ...m,
            id: result.id || m.id,
            status: result.status === 'ok' ? 'sent' : 'failed',
            ts: result.payload?.ts || m.ts,
          };
        }
        return m;
      }));

      return { ok: true, result };
    } catch (err) {
      setMessages(prev => prev.map(m => (m.tempId === tempId ? { ...m, status: 'failed' } : m)));
      return { ok: false, error: err };
    }
  }, [roomId]);

  const setTyping = useCallback((isTyping = true) => {
    websocketService.sendTyping(roomId, isTyping);
  }, [roomId]);

  const markDelivered = useCallback((messageId) => {
    websocketService.sendDeliveryReceipt(messageId);
    setMessages(prev => prev.map(m => (m.id === messageId ? { ...m, status: 'delivered' } : m)));
  }, []);

  const markRead = useCallback((messageId) => {
    websocketService.sendMessage({ type: 'read', id: messageId, roomId }, 5000).catch(() => {});
    setMessages(prev => prev.map(m => (m.id === messageId ? { ...m, status: 'read' } : m)));
  }, [roomId]);

  return {
    messages,
    send,
    setTyping,
    markDelivered,
    markRead,
    rawService: websocketService,
  };
};

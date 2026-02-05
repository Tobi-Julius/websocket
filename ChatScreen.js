// ChatScreen.js
import React, { useState } from 'react';
import { View, TextInput, Button, FlatList, Text, TouchableOpacity } from 'react-native';
import { useChat } from '../hooks/useChat';

export const ChatScreen = ({ roomId }) => {
  const { messages, send, setTyping, markDelivered, markRead } = useChat({ roomId });
  const [text, setText] = useState('');

  const handleSend = async () => {
    if (!text.trim()) return;
    setText('');
    const { ok } = await send(text);
    if (!ok) {
      console.warn('send failed');
    }
  };

  return (
    <View style={{ flex: 1, padding: 12 }}>
      <FlatList
        data={messages}
        keyExtractor={item => item.id || item.tempId}
        renderItem={({ item }) => (
          <TouchableOpacity onPress={() => {
            if (item.status !== 'delivered') markDelivered(item.id);
            else markRead(item.id);
          }}>
            <View style={{ padding: 8, backgroundColor: item.senderId === 'me' ? '#def' : '#fff', marginVertical: 4, borderRadius: 8 }}>
              <Text>{item.content}</Text>
              <Text style={{ fontSize: 10 }}>{item.status} • {item.ts}</Text>
            </View>
          </TouchableOpacity>
        )}
      />

      <View style={{ flexDirection: 'row', gap: 8, alignItems: 'center' }}>
        <TextInput
          style={{ flex: 1, borderWidth: 1, borderRadius: 8, padding: 8 }}
          placeholder="Message..."
          value={text}
          onChangeText={t => { setText(t); setTyping(!!t.trim()); }}
        />
        <Button title="Send" onPress={handleSend} />
      </View>
    </View>
  );
};

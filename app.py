import asyncio
import json
import websockets
import os
from datetime import datetime
from collections import defaultdict

# Хранилища данных
connected_clients = {}  # websocket -> nickname
client_rooms = {}  # websocket -> room
private_messages = defaultdict(list)  # nickname -> [messages]
rooms = defaultdict(set)  # room_name -> {websockets}
message_history = []  # последние 100 сообщений
MAX_HISTORY = 100

class MessengerServer:
    def __init__(self):
        self.connected_clients = {}
        self.client_rooms = {}
        self.rooms = {'general': set()}
        self.message_history = []
        
    async def broadcast_to_room(self, room, message, exclude=None):
        """Отправить сообщение всем в комнате"""
        if room in self.rooms:
            tasks = []
            for client in self.rooms[room]:
                if client != exclude and client in self.connected_clients:
                    tasks.append(client.send(json.dumps(message)))
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
    
    async def send_private_message(self, to_nickname, from_nickname, message):
        """Отправить личное сообщение"""
        # Ищем клиента по никнейму
        target_client = None
        for client, nick in self.connected_clients.items():
            if nick == to_nickname:
                target_client = client
                break
        
        msg_data = {
            'type': 'private',
            'from': from_nickname,
            'message': message,
            'time': datetime.now().strftime("%H:%M")
        }
        
        if target_client:
            await target_client.send(json.dumps(msg_data))
        
        # Сохраняем историю личных сообщений
        private_messages[to_nickname].append({
            'from': from_nickname,
            'message': message,
            'time': datetime.now().strftime("%H:%M")
        })
        
        return target_client is not None
    
    async def get_online_users(self):
        """Получить список онлайн пользователей"""
        return list(self.connected_clients.values())
    
    async def handler(self, websocket):
        nickname = None
        current_room = 'general'
        
        try:
            # Приветствие и регистрация
            data = await websocket.recv()
            data = json.loads(data)
            
            if data['type'] == 'login':
                nickname = data['nickname']
                self.connected_clients[websocket] = nickname
                self.client_rooms[websocket] = 'general'
                self.rooms['general'].add(websocket)
                
                # Отправляем историю новому пользователю
                history_data = {
                    'type': 'history',
                    'messages': self.message_history[-20:]  # последние 20 сообщений
                }
                await websocket.send(json.dumps(history_data))
                
                # Отправляем список пользователей
                await self.broadcast_user_list()
                
                # Уведомляем всех
                await self.broadcast_to_room('general', {
                    'type': 'system',
                    'message': f"{nickname} присоединился к чату 🎉"
                })
                
                print(f"✅ {nickname} подключился | Всего: {len(self.connected_clients)}")
            
            # Основной цикл обработки сообщений
            async for message in websocket:
                data = json.loads(message)
                msg_type = data.get('type', 'message')
                
                if msg_type == 'message':
                    # Обычное сообщение в комнату
                    msg_data = {
                        'type': 'message',
                        'nickname': nickname,
                        'message': data['message'],
                        'room': current_room,
                        'time': datetime.now().strftime("%H:%M")
                    }
                    
                    # Сохраняем в историю
                    self.message_history.append(msg_data)
                    if len(self.message_history) > MAX_HISTORY:
                        self.message_history.pop(0)
                    
                    # Отправляем в комнату
                    await self.broadcast_to_room(current_room, msg_data)
                    print(f"💬 [{current_room}] {nickname}: {data['message']}")
                
                elif msg_type == 'private':
                    # Личное сообщение
                    to_user = data['to']
                    success = await self.send_private_message(to_user, nickname, data['message'])
                    
                    # Отправляем отправителю статус доставки
                    await websocket.send(json.dumps({
                        'type': 'status',
                        'message': f"Сообщение для {to_user} {'доставлено' if success else 'не доставлен (пользователь оффлайн)'}"
                    }))
                
                elif msg_type == 'join_room':
                    # Переключение комнаты
                    new_room = data['room']
                    
                    # Выходим из старой комнаты
                    if current_room in self.rooms:
                        self.rooms[current_room].discard(websocket)
                    
                    # Заходим в новую
                    current_room = new_room
                    if new_room not in self.rooms:
                        self.rooms[new_room] = set()
                    self.rooms[new_room].add(websocket)
                    self.client_rooms[websocket] = new_room
                    
                    await websocket.send(json.dumps({
                        'type': 'system',
                        'message': f"Вы перешли в комнату #{new_room}"
                    }))
                    
                    await self.broadcast_to_room(new_room, {
                        'type': 'system',
                        'message': f"{nickname} присоединился к комнате #{new_room}"
                    })
                
                elif msg_type == 'typing':
                    # Индикатор набора текста
                    await self.broadcast_to_room(current_room, {
                        'type': 'typing',
                        'nickname': nickname,
                        'is_typing': data['is_typing']
                    }, exclude=websocket)
                
                elif msg_type == 'get_users':
                    # Запрос списка пользователей
                    await websocket.send(json.dumps({
                        'type': 'user_list',
                        'users': await self.get_online_users()
                    }))
        
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            # Очистка при отключении
            if websocket in self.connected_clients:
                nickname = self.connected_clients[websocket]
                current_room = self.client_rooms.get(websocket, 'general')
                
                # Удаляем из комнат
                for room in self.rooms.values():
                    room.discard(websocket)
                
                del self.connected_clients[websocket]
                if websocket in self.client_rooms:
                    del self.client_rooms[websocket]
                
                # Уведомляем всех
                await self.broadcast_to_room(current_room, {
                    'type': 'system',
                    'message': f"{nickname} покинул чат 👋"
                })
                
                await self.broadcast_user_list()
                print(f"📤 {nickname} отключился | Всего: {len(self.connected_clients)}")
    
    async def broadcast_user_list(self):
        """Отправить всем обновлённый список пользователей"""
        users = await self.get_online_users()
        user_list_msg = {
            'type': 'user_list',
            'users': users
        }
        
        tasks = []
        for client in self.connected_clients.keys():
            tasks.append(client.send(json.dumps(user_list_msg)))
        
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
    
    async def start(self):
        port = int(os.environ.get("PORT", 10000))
        async with websockets.serve(self.handler, "0.0.0.0", port):
            print("=" * 60)
            print("   🚀 MODERN MESSENGER ULTIMATE EDITION 🚀")
            print("=" * 60)
            print(f"✅ Сервер запущен на порту {port}")
            print(f"📊 Функции:")
            print(f"   • Общие чаты (комнаты)")
            print(f"   • Личные сообщения")
            print(f"   • История сообщений")
            print(f"   • Список онлайн пользователей")
            print(f"   • Индикатор набора текста")
            print(f"   • Системные уведомления")
            print("=" * 60)
            await asyncio.Future()

if __name__ == "__main__":
    server = MessengerServer()
    asyncio.run(server.start())
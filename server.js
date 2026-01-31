// server_global.js
const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');
const url = require('url');



console.log("🎮 GLOBAL MULTIPLAYER SERVER v2.0");
console.log("==================================");

// Configurazione produzione
const CONFIG = {
    PORT: process.env.PORT || 3000,
    MAX_ROOMS: 1000,
    MAX_PLAYERS_PER_ROOM: 2,
    HEARTBEAT_INTERVAL: 25000,
    ROOM_TIMEOUT: 10 * 60 * 1000, // 10 minuti
    ALLOWED_ORIGINS: ['*'], // '*' per permettere tutto
    LOG_LEVEL: 'debug' // 'debug', 'info', 'error'
};

// Database in memoria (in produzione usa Redis/PostgreSQL)
const rooms = new Map();      // roomCode -> roomData
const players = new Map();    // playerId -> playerData
const connections = new Map(); // ws -> playerId

// Statistiche
const stats = {
    totalConnections: 0,
    activeConnections: 0,
    roomsCreated: 0,
    gamesPlayed: 0,
    startTime: Date.now()
};

// 🔥 SERVER HTTP PER HEALTH CHECK
const server = http.createServer((req, res) => {
    const parsedUrl = url.parse(req.url, true);
    
    // CORS headers
    const corsHeaders = {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
        'Access-Control-Allow-Headers': 'Content-Type, Authorization',
        'Access-Control-Max-Age': '86400'
    };

    // Preflight requests
    if (req.method === 'OPTIONS') {
        res.writeHead(204, corsHeaders);
        res.end();
        return;
    }

    // API Endpoints
    switch(parsedUrl.pathname) {
        case '/':
        case '/status':
            corsHeaders['Content-Type'] = 'application/json';
            res.writeHead(200, corsHeaders);
            res.end(JSON.stringify({
                status: 'online',
                server: 'Global Multiplayer Game Server',
                version: '2.0',
                uptime: Math.floor((Date.now() - stats.startTime) / 1000),
                stats: {
                    totalConnections: stats.totalConnections,
                    activeConnections: stats.activeConnections,
                    activeRooms: rooms.size,
                    activePlayers: players.size,
                    roomsCreated: stats.roomsCreated,
                    gamesPlayed: stats.gamesPlayed
                },
                config: {
                    maxPlayersPerRoom: CONFIG.MAX_PLAYERS_PER_ROOM,
                    port: CONFIG.PORT,
                    region: process.env.REGION || 'global'
                },
                timestamp: Date.now()
            }));
            break;

        case '/create-room':
            corsHeaders['Content-Type'] = 'application/json';
            res.writeHead(200, corsHeaders);
            
            const roomCode = generateRoomCode();
            rooms.set(roomCode, {
                code: roomCode,
                players: new Map(),
                gameStarted: false,
                host: null,
                createdAt: Date.now(),
                lastActivity: Date.now(),
                settings: {
                    maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM,
                    private: false
                }
            });
            
            stats.roomsCreated++;
            
            res.end(JSON.stringify({
                success: true,
                roomCode: roomCode,
                message: 'Room created successfully',
                joinUrl: `ws://${req.headers.host}?room=${roomCode}`
            }));
            break;

        case '/list-rooms':
            corsHeaders['Content-Type'] = 'application/json';
            res.writeHead(200, corsHeaders);
            
            const publicRooms = [];
            for (const [code, room] of rooms) {
                if (!room.settings.private && room.players.size < CONFIG.MAX_PLAYERS_PER_ROOM) {
                    publicRooms.push({
                        code: code,
                        players: room.players.size,
                        maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM,
                        created: room.createdAt
                    });
                }
            }
            
            res.end(JSON.stringify({
                success: true,
                rooms: publicRooms,
                count: publicRooms.length
            }));
            break;

        default:
            corsHeaders['Content-Type'] = 'text/plain';
            res.writeHead(200, corsHeaders);
            res.end(`🌍 Global Multiplayer Server\n\nEndpoints:\n- /status - Server status\n- /create-room - Create new room\n- /list-rooms - List public rooms\n\nUse WebSocket: ws://${req.headers.host}`);
    }
});

// 🔥 WEBSOCKET SERVER PRODUCTION-GRADE
const wss = new WebSocket.Server({
    server,
    clientTracking: true,
    perMessageDeflate: {
        zlibDeflateOptions: {
            chunkSize: 1024,
            memLevel: 7,
            level: 3
        },
        zlibInflateOptions: {
            chunkSize: 10 * 1024
        },
        clientNoContextTakeover: true,
        serverNoContextTakeover: true,
        serverMaxWindowBits: 10,
        concurrencyLimit: 10,
        threshold: 1024
    },
    verifyClient: (info, callback) => {
        const clientIP = info.req.socket.remoteAddress;
        const origin = info.origin || 'unknown';
        
        if (CONFIG.LOG_LEVEL === 'debug') {
            console.log(`🔗 Connection attempt from: ${clientIP} (Origin: ${origin})`);
        }
        
        // Accetta tutte le connessioni (puoi aggiungere whitelist/blacklist)
        callback(true, 101, 'Connection accepted', {
            'Sec-WebSocket-Protocol': 'godot-multiplayer',
            'Access-Control-Allow-Origin': '*'
        });
    }
});

// 🔥 GESTIONE CONNESSIONI
wss.on('connection', (ws, req) => {
    const clientIP = req.socket.remoteAddress;
    const playerId = `player_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    
    stats.totalConnections++;
    stats.activeConnections++;
    
    console.log(`✅ New connection: ${playerId} from ${clientIP}`);
    
    // Salva connessione
    connections.set(ws, playerId);
    
    // Heartbeat per mantenere connessione
    const heartbeatInterval = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
            try {
                ws.ping();
            } catch (e) {
                // Connection lost
            }
        }
    }, CONFIG.HEARTBEAT_INTERVAL);
    
    // 🔥 INVIA INFO INIZIALE AL CLIENT
    const initMessage = {
        type: 'server_init',
        playerId: playerId,
        serverTime: Date.now(),
        serverVersion: '2.0',
        maxPlayersPerRoom: CONFIG.MAX_PLAYERS_PER_ROOM,
        message: 'Connected to global server'
    };
    
    safeSend(ws, initMessage);
    
    // 🔥 GESTIONE MESSAGGI
    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message.toString());
            
            if (CONFIG.LOG_LEVEL === 'debug') {
                console.log(`📨 ${playerId}: ${data.type}`, data.room ? `[Room: ${data.room}]` : '');
            }
            
            // Aggiorna ultima attività
            const player = players.get(playerId);
            if (player) {
                player.lastActivity = Date.now();
            }
            
            // Gestisci tipo messaggio
            switch(data.type) {
                case 'join_room':
                    handleJoinRoom(ws, playerId, data);
                    break;
                    
                case 'create_room':
                    handleCreateRoom(ws, playerId, data);
                    break;
                    
                case 'leave_room':
                    handleLeaveRoom(playerId, data);
                    break;
                    
                case 'start_game':
                    handleStartGame(playerId, data);
                    break;
                    
                case 'player_ready':
                    handlePlayerReady(playerId, data);
                    break;
                    
                case 'game_action':
                    handleGameAction(playerId, data);
                    break;
                    
                case 'chat_message':
                    handleChatMessage(playerId, data);
                    break;
                    
                case 'ping':
                    safeSend(ws, { type: 'pong', timestamp: Date.now() });
                    break;
                    
                default:
                    console.log(`❓ Unknown message type from ${playerId}: ${data.type}`);
            }
        } catch (error) {
            console.error(`❌ Parse error from ${playerId}:`, error.message);
            safeSend(ws, { 
                type: 'error', 
                message: 'Invalid message format',
                details: error.message 
            });
        }
    });
    
    // 🔥 GESTIONE ERRORI
    ws.on('error', (error) => {
        console.error(`💥 WebSocket error ${playerId}:`, error.message);
        clearInterval(heartbeatInterval);
    });
    
    // 🔥 GESTIONE CHIUSURA
    ws.on('close', (code, reason) => {
        console.log(`🚪 Disconnected ${playerId}: ${code} - ${reason || 'No reason'}`);
        clearInterval(heartbeatInterval);
        handleDisconnection(playerId);
        stats.activeConnections--;
    });
    
    // 🔥 PONG HANDLER
    ws.on('pong', () => {
        if (CONFIG.LOG_LEVEL === 'debug') {
            console.log(`🏓 Pong from ${playerId}`);
        }
    });
});

// 🔥 FUNZIONI PRINCIPALI
function handleJoinRoom(ws, playerId, data) {
    const { room, name = `Player_${playerId.slice(-4)}` } = data;
    
    if (!room || room.trim() === '') {
        safeSend(ws, { 
            type: 'error', 
            message: 'Room code is required' 
        });
        return;
    }
    
    // Cerca stanza
    const roomData = rooms.get(room.toUpperCase());
    
    if (!roomData) {
        safeSend(ws, { 
            type: 'error', 
            message: 'Room not found',
            room: room 
        });
        return;
    }
    
    // Controlla se stanza piena
    if (roomData.players.size >= CONFIG.MAX_PLAYERS_PER_ROOM) {
        safeSend(ws, { 
            type: 'error', 
            message: 'Room is full',
            room: room,
            currentPlayers: roomData.players.size,
            maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM
        });
        return;
    }
    
    // Controlla se gioco già iniziato
    if (roomData.gameStarted) {
        safeSend(ws, { 
            type: 'error', 
            message: 'Game already started',
            room: room 
        });
        return;
    }
    
    // Aggiungi player alla stanza
    roomData.players.set(playerId, {
        id: playerId,
        name: name,
        ws: ws,
        ready: false,
        joinedAt: Date.now()
    });
    
    roomData.lastActivity = Date.now();
    
    // Salva info player globale
    players.set(playerId, {
        id: playerId,
        name: name,
        room: room,
        ws: ws,
        lastActivity: Date.now(),
        isHost: roomData.players.size === 1
    });
    
    // Se è il primo player, è host
    if (roomData.players.size === 1) {
        roomData.host = playerId;
        players.get(playerId).isHost = true;
        
        console.log(`👑 ${playerId} is HOST of room ${room}`);
        
        safeSend(ws, {
            type: 'room_joined',
            success: true,
            room: room,
            playerId: playerId,
            isHost: true,
            message: 'You created the room. Waiting for opponent...',
            roomData: {
                code: room,
                players: 1,
                maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM,
                host: playerId
            }
        });
    } else {
        // Notifica TUTTI i player nella stanza
        broadcastToRoom(room, {
            type: 'player_joined',
            playerId: playerId,
            playerName: name,
            room: room,
            totalPlayers: roomData.players.size,
            timestamp: Date.now()
        });
        
        // Risposta al nuovo player
        safeSend(ws, {
            type: 'room_joined',
            success: true,
            room: room,
            playerId: playerId,
            isHost: false,
            message: 'Joined room successfully',
            roomData: {
                code: room,
                players: roomData.players.size,
                maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM,
                host: roomData.host
            }
        });
        
        // Se stanza è completa (2 player), notifica
        if (roomData.players.size === CONFIG.MAX_PLAYERS_PER_ROOM) {
            broadcastToRoom(room, {
                type: 'room_full',
                room: room,
                message: 'Room is full! Host can start the game.',
                players: Array.from(roomData.players.values()).map(p => ({
                    id: p.id,
                    name: p.name,
                    isHost: p.id === roomData.host
                })),
                canStart: true,
                timestamp: Date.now()
            });
        }
    }
    
    console.log(`🚪 ${playerId} joined room ${room} (${roomData.players.size}/${CONFIG.MAX_PLAYERS_PER_ROOM})`);
}

function handleCreateRoom(ws, playerId, data) {
    const { name = `Player_${playerId.slice(-4)}`, private = false } = data;
    
    // Genera codice stanza
    const roomCode = generateRoomCode();
    
    // Crea nuova stanza
    const roomData = {
        code: roomCode,
        players: new Map(),
        gameStarted: false,
        host: playerId,
        createdAt: Date.now(),
        lastActivity: Date.now(),
        settings: {
            maxPlayers: CONFIG.MAX_PLAYERS_PER_ROOM,
            private: private
        }
    };
    
    rooms.set(roomCode, roomData);
    stats.roomsCreated++;
    
    // Aggiungi creator come primo player
    roomData.players.set(playerId, {
        id: playerId,
        name: name,
        ws: ws,
        ready: true,
        joinedAt: Date.now()
    });
    
    // Salva info player
    players.set(playerId, {
        id: playerId,
        name: name,
        room: roomCode,
        ws: ws,
        lastActivity: Date.now(),
        isHost: true
    });
    
    console.log(`🏠 Room created: ${roomCode} by ${playerId}`);
    
    safeSend(ws, {
        type: 'room_created',
        success: true,
        roomCode: roomCode,
        playerId: playerId,
        isHost: true,
        message: 'Room created successfully',
        shareCode: roomCode,
        joinUrl: `ws://[server-ip]?room=${roomCode}`,
        timestamp: Date.now()
    });
}

function handleStartGame(playerId, data) {
    const player = players.get(playerId);
    if (!player || !player.room) return;
    
    const room = rooms.get(player.room);
    if (!room) return;
    
    // Solo l'host può avviare
    if (room.host !== playerId) {
        safeSend(player.ws, {
            type: 'error',
            message: 'Only host can start the game'
        });
        return;
    }
    
    // Controlla se ci sono almeno 2 player
    if (room.players.size < 2) {
        safeSend(player.ws, {
            type: 'error',
            message: 'Need at least 2 players to start'
        });
        return;
    }
    
    room.gameStarted = true;
    stats.gamesPlayed++;
    
    console.log(`🏁 Game started in room ${room.code}`);
    
    // Notifica a TUTTI i player
    broadcastToRoom(room.code, {
        type: 'game_starting',
        room: room.code,
        message: 'Game is starting!',
        players: Array.from(room.players.values()).map(p => ({
            id: p.id,
            name: p.name
        })),
        timestamp: Date.now(),
        countdown: 3
    });
    
    // Countdown prima di iniziare
    setTimeout(() => {
        broadcastToRoom(room.code, {
            type: 'game_started',
            room: room.code,
            message: 'GO!',
            timestamp: Date.now(),
            gameId: `game_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`
        });
    }, 3000);
}

function handleGameAction(playerId, data) {
    const player = players.get(playerId);
    if (!player || !player.room) return;
    
    const room = rooms.get(player.room);
    if (!room || !room.gameStarted) return;
    
    // Invia azione a tutti tranne al sender
    broadcastToRoom(room.code, {
        type: 'game_action',
        action: data.action,
        data: data.data,
        playerId: playerId,
        playerName: player.name,
        timestamp: Date.now()
    }, player.ws);
}

function handleDisconnection(playerId) {
    const player = players.get(playerId);
    if (!player) return;
    
    const roomCode = player.room;
    
    if (roomCode) {
        const room = rooms.get(roomCode);
        if (room) {
            // Rimuovi player dalla stanza
            room.players.delete(playerId);
            room.lastActivity = Date.now();
            
            console.log(`🚪 ${playerId} left room ${roomCode}`);
            
            // Se la stanza è vuota, eliminala
            if (room.players.size === 0) {
                rooms.delete(roomCode);
                console.log(`🗑️  Room ${roomCode} deleted (empty)`);
            } else {
                // Notifica agli altri player
                broadcastToRoom(roomCode, {
                    type: 'player_left',
                    playerId: playerId,
                    playerName: player.name,
                    room: roomCode,
                    remainingPlayers: room.players.size,
                    timestamp: Date.now()
                });
                
                // Se era l'host, assegna nuovo host
                if (room.host === playerId && room.players.size > 0) {
                    const newHostId = Array.from(room.players.keys())[0];
                    room.host = newHostId;
                    
                    const newHost = players.get(newHostId);
                    if (newHost) {
                        newHost.isHost = true;
                    }
                    
                    broadcastToRoom(roomCode, {
                        type: 'new_host',
                        playerId: newHostId,
                        playerName: newHost?.name || 'Unknown',
                        message: 'New host assigned',
                        timestamp: Date.now()
                    });
                }
            }
        }
    }
    
    // Rimuovi connessione
    for (const [ws, pid] of connections) {
        if (pid === playerId) {
            connections.delete(ws);
            break;
        }
    }
    
    // Rimuovi player
    players.delete(playerId);
}

// 🔥 FUNZIONI UTILITY
function generateRoomCode() {
    const chars = 'ABCDEFGHIJKLMNPQRSTUVWXYZ123456789'; // Rimuove O/0 per evitare confusione
    let code = '';
    for (let i = 0; i < 6; i++) {
        code += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return code;
}

function broadcastToRoom(roomCode, message, excludeWs = null) {
    const room = rooms.get(roomCode);
    if (!room) return;
    
    const jsonMessage = JSON.stringify(message);
    
    for (const [playerId, playerData] of room.players) {
        const player = players.get(playerId);
        if (player && player.ws && player.ws.readyState === WebSocket.OPEN) {
            if (excludeWs && player.ws === excludeWs) continue;
            
            try {
                player.ws.send(jsonMessage);
            } catch (error) {
                console.error(`❌ Broadcast error to ${playerId}:`, error.message);
            }
        }
    }
}

function safeSend(ws, data) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        try {
            ws.send(JSON.stringify(data));
            return true;
        } catch (error) {
            console.error('❌ Send error:', error.message);
            return false;
        }
    }
    return false;
}

// 🔥 PULIZIA STANZE INATTIVE
setInterval(() => {
    const now = Date.now();
    let cleaned = 0;
    
    for (const [roomCode, room] of rooms) {
        if (now - room.lastActivity > CONFIG.ROOM_TIMEOUT) {
            // Notifica player prima di chiudere
            broadcastToRoom(roomCode, {
                type: 'room_timeout',
                message: 'Room closed due to inactivity',
                room: roomCode,
                timestamp: now
            });
            
            // Rimuovi tutti i player
            for (const playerId of room.players.keys()) {
                players.delete(playerId);
            }
            
            rooms.delete(roomCode);
            cleaned++;
        }
    }
    
    if (cleaned > 0 && CONFIG.LOG_LEVEL === 'debug') {
        console.log(`🧹 Cleaned ${cleaned} inactive rooms`);
    }
}, 60000); // Controlla ogni minuto

// 🔥 AVVIO SERVER
server.listen(CONFIG.PORT, '0.0.0.0', () => {
    console.log(`\n🎮 ====== SERVER GLOBALE AVVIATO ======`);
    console.log(`✅ Porta: ${CONFIG.PORT}`);
    console.log(`✅ Indirizzo: 0.0.0.0 (globale)`);
    console.log(`✅ Max players per room: ${CONFIG.MAX_PLAYERS_PER_ROOM}`);
    console.log(`\n🌍 INDIRIZZI:`);
    console.log(`   WebSocket: ws://[SERVER-IP]:${CONFIG.PORT}`);
    console.log(`   HTTP Status: http://[SERVER-IP]:${CONFIG.PORT}/status`);
    console.log(`   Create Room: http://[SERVER-IP]:${CONFIG.PORT}/create-room`);
    console.log(`\n📱 Pronto per connessioni GLOBALI!`);
    console.log(`   - PC e Mobile su reti diverse`);
    console.log(`   - Da qualsiasi parte del mondo`);
    console.log(`   - 24/7 disponibile`);
    console.log(`========================================\n`);
    
    // Mostra IP pubblico se disponibile
    require('dns').lookup(require('os').hostname(), (err, addr) => {
        if (!err) {
            console.log(`🌐 IP Locale: ${addr}`);
        }
    });
});

// Gestione shutdown
process.on('SIGINT', () => {
    console.log('\n🛑 Stopping server...');
    
    // Notifica tutti i player
    for (const [playerId, player] of players) {
        if (player.ws && player.ws.readyState === WebSocket.OPEN) {
            safeSend(player.ws, {
                type: 'server_shutdown',
                message: 'Server is restarting. Please reconnect in a moment.',
                timestamp: Date.now()
            });
            player.ws.close(1001, 'Server shutdown');
        }
    }
    
    server.close(() => {
        console.log('✅ Server stopped');
        process.exit(0);
    });
});
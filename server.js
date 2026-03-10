// ============================================================================
// Project Inertia — WebSocket Matchmaking & Relay Server v2
// ルーム一覧 + 合言葉ルーム + 入力リレー + キャラ選択同期
// ============================================================================

const WebSocket = require("ws");
const http = require("http");

const PORT = process.env.PORT || 8765;

// HTTPサーバー（Render.comのヘルスチェック + WebSocketアップグレード用）
const httpServer = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      rooms: rooms ? rooms.size : 0,
      uptime: process.uptime()
    }));
  } else {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("Project Inertia Server - OK");
  }
});

// WebSocketサーバー（HTTPサーバーにアタッチ）
const server = new WebSocket.Server({ server: httpServer });

// =====================================================================
// メッセージタイプ（Unity側と一致させる）
// =====================================================================
const MSG = {
  INPUT: 0x01,
  CHAR_SELECT: 0x10,
  READY: 0x11,
  MATCH_START: 0x12,
  PING: 0x20,
  PONG: 0x21,
  SYNC_CHECK: 0x30,
  DISCONNECT: 0xFF,
  // サーバー固有
  LOBBY_INFO: 0x40,
  MATCH_FOUND: 0x41,
  ASSIGN_PLAYER: 0x42,
  CREATE_ROOM: 0x43,
  JOIN_ROOM: 0x44,
  ROOM_LIST: 0x45,
  ROOM_CREATED: 0x46,
  ERROR: 0xFE,
};

// =====================================================================
// ルーム管理
// =====================================================================

/** @type {Map<string, Room>} */
const rooms = new Map();
let roomIdCounter = 0;

class Room {
  constructor(id, isPrivate = false, code = "") {
    this.id = id;
    this.players = [null, null]; // [P1, P2]
    this.characters = [null, null];
    this.ready = [false, false];
    this.matchStarted = false;
    this.createdAt = Date.now();
    this.isPrivate = isPrivate;
    this.code = code; // 合言葉（4桁）
    this.hostCharIndex = 1; // ホストのデフォルトキャラ（Edge）
  }

  addPlayer(ws) {
    if (this.players[0] === null) {
      this.players[0] = ws;
      ws.playerIndex = 0;
      ws.roomId = this.id;
      return 0;
    } else if (this.players[1] === null) {
      this.players[1] = ws;
      ws.playerIndex = 1;
      ws.roomId = this.id;
      return 1;
    }
    return -1;
  }

  getOpponent(playerIndex) {
    return this.players[playerIndex === 0 ? 1 : 0];
  }

  isFull() {
    return this.players[0] !== null && this.players[1] !== null;
  }

  isWaiting() {
    return this.players[0] !== null && this.players[1] === null && !this.matchStarted;
  }

  removePlayer(ws) {
    const idx = this.players.indexOf(ws);
    if (idx !== -1) {
      this.players[idx] = null;
      this.ready[idx] = false;
      this.characters[idx] = null;
    }
  }

  isEmpty() {
    return this.players[0] === null && this.players[1] === null;
  }

  // ルーム一覧用の情報を返す
  toListEntry() {
    return {
      roomId: this.id,
      hostChar: this.hostCharIndex,
      createdAt: this.createdAt,
      isPrivate: this.isPrivate,
    };
  }
}

// =====================================================================
// 接続ハンドリング
// =====================================================================

server.on("connection", (ws) => {
  console.log(`[Connect] New client connected. Total: ${server.clients.size}`);

  ws.isAlive = true;
  ws.playerIndex = -1;
  ws.roomId = null;
  ws.pingTime = 0;
  ws.inLobby = true; // ロビー（ルーム未参加）状態

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data) => {
    try {
      handleMessage(ws, data);
    } catch (err) {
      console.error("[Error] Message handling:", err.message);
      sendError(ws, "Invalid message");
    }
  });

  ws.on("close", () => {
    console.log(`[Disconnect] Client disconnected. Room: ${ws.roomId}`);
    handleDisconnect(ws);
  });

  ws.on("error", (err) => {
    console.error("[Error] WebSocket:", err.message);
  });

  // 接続成功 → ロビー状態を通知（ルーム一覧を即座に送信）
  sendLobbyInfo(ws, "connected", "サーバーに接続しました");
  sendRoomList(ws);
});

// =====================================================================
// メッセージハンドリング
// =====================================================================

function handleMessage(ws, rawData) {
  const buf = Buffer.from(rawData);
  if (buf.length < 1) return;

  const msgType = buf[0];
  const payload = buf.slice(1);

  switch (msgType) {
    case MSG.INPUT:
      // デバッグ: INPUT をログ（初期20フレーム + 60フレームごと）
      if (!ws._inputCount) ws._inputCount = 0;
      ws._inputCount++;
      if (ws._inputCount <= 20 || ws._inputCount % 60 === 0) {
        const frame = payload.length >= 4 ? payload.readInt32LE(0) : '?';
        const room = rooms.get(ws.roomId);
        const opp = room ? room.getOpponent(ws.playerIndex) : null;
        const oppState = opp ? (opp.readyState === WebSocket.OPEN ? 'OPEN' : `state=${opp.readyState}`) : 'NONE';
        console.log(`[Input] P${ws.playerIndex} frame=${frame} len=${buf.length} opponent=${oppState} room=${ws.roomId} total=${ws._inputCount}`);
      }
      relayToOpponent(ws, rawData);
      break;

    case MSG.CREATE_ROOM:
      handleCreateRoom(ws, payload);
      break;

    case MSG.JOIN_ROOM:
      handleJoinRoom(ws, payload);
      break;

    case MSG.CHAR_SELECT:
      handleCharSelect(ws, payload);
      break;

    case MSG.READY:
      handleReady(ws);
      break;

    case MSG.PING:
      const pongBuf = Buffer.alloc(1 + payload.length);
      pongBuf[0] = MSG.PONG;
      payload.copy(pongBuf, 1);
      ws.send(pongBuf);
      break;

    case MSG.SYNC_CHECK:
      relayToOpponent(ws, rawData);
      break;

    default:
      console.log(`[Msg] Unknown type: 0x${msgType.toString(16)}`);
  }
}

// =====================================================================
// ルーム作成
// =====================================================================

function handleCreateRoom(ws, payload) {
  // すでにルームにいる場合は無視
  if (ws.roomId !== null) {
    sendError(ws, "すでにルームに参加しています");
    return;
  }

  let isPrivate = false;
  let code = "";
  let hostChar = 1; // デフォルト: Edge

  try {
    const json = JSON.parse(payload.toString("utf8"));
    isPrivate = json.isPrivate || false;
    hostChar = json.hostChar !== undefined ? json.hostChar : 1;
    if (isPrivate) {
      // 4桁コード生成（クライアントから受け取るか、サーバーで生成）
      code = json.code || generateRoomCode();
    }
  } catch (e) {
    // ペイロードなしの場合はデフォルト値を使用
  }

  const roomId = `room_${++roomIdCounter}`;
  const room = new Room(roomId, isPrivate, code);
  room.hostCharIndex = hostChar;
  rooms.set(roomId, room);

  // ホストをP1として追加
  room.addPlayer(ws);
  ws.inLobby = false;

  console.log(`[Room] Created ${roomId} (private: ${isPrivate}, code: ${code})`);

  // ルーム作成成功を通知
  sendRoomCreated(ws, roomId, code);
  sendAssignPlayer(ws, 0, roomId);
  sendLobbyInfo(ws, "waiting_in_room", "相手の参加を待っています...");

  // 全ロビーのクライアントにルーム一覧を更新
  broadcastRoomList();
}

// =====================================================================
// ルーム参加
// =====================================================================

function handleJoinRoom(ws, payload) {
  if (ws.roomId !== null) {
    sendError(ws, "すでにルームに参加しています");
    return;
  }

  let targetRoomId = null;
  let targetCode = null;

  try {
    const json = JSON.parse(payload.toString("utf8"));
    targetRoomId = json.roomId || null;
    targetCode = json.code || null;
  } catch (e) {
    sendError(ws, "参加リクエストの解析に失敗しました");
    return;
  }

  let room = null;

  if (targetCode) {
    // 合言葉で参加
    for (const [id, r] of rooms) {
      if (r.code === targetCode && r.isWaiting()) {
        room = r;
        break;
      }
    }
    if (!room) {
      sendError(ws, "合言葉のルームが見つかりません");
      sendLobbyInfo(ws, "error", `合言葉「${targetCode}」のルームが見つかりません`);
      return;
    }
  } else if (targetRoomId) {
    // ルームIDで参加
    room = rooms.get(targetRoomId);
    if (!room || !room.isWaiting()) {
      sendError(ws, "ルームが見つからないか、満員です");
      sendLobbyInfo(ws, "error", "ルームが見つからないか、すでに満員です");
      return;
    }
  } else {
    sendError(ws, "ルームIDまたは合言葉が必要です");
    return;
  }

  // ルームに参加
  const playerIdx = room.addPlayer(ws);
  if (playerIdx < 0) {
    sendError(ws, "ルームが満員です");
    return;
  }

  ws.inLobby = false;

  console.log(`[Room] ${ws.roomId}: Player joined as P${playerIdx + 1}`);

  // 参加者にプレイヤーインデックスを通知
  sendAssignPlayer(ws, playerIdx, room.id);

  // 両者にマッチ成立を通知
  const host = room.players[0];
  if (host && host.readyState === WebSocket.OPEN) {
    sendLobbyInfo(host, "matched", "対戦相手が見つかりました！");
  }
  sendLobbyInfo(ws, "matched", "対戦相手が見つかりました！");

  // 全ロビーのクライアントにルーム一覧を更新
  broadcastRoomList();
}

// =====================================================================
// キャラ選択 & Ready
// =====================================================================

function handleCharSelect(ws, payload) {
  if (ws.roomId === null) return;
  const room = rooms.get(ws.roomId);
  if (!room) return;

  const charIndex = payload.length > 0 ? payload[0] : 0;
  room.characters[ws.playerIndex] = charIndex;

  // ホストのキャラ情報を更新（ルーム一覧表示用）
  if (ws.playerIndex === 0) {
    room.hostCharIndex = charIndex;
    // ルーム内待機中なら一覧を更新
    if (room.isWaiting()) broadcastRoomList();
  }

  // 対戦相手にリレー
  relayToOpponent(ws, Buffer.concat([Buffer.from([MSG.CHAR_SELECT]), payload]));

  console.log(`[CharSelect] Room ${ws.roomId}: P${ws.playerIndex + 1} → char ${charIndex}`);
}

function handleReady(ws) {
  if (ws.roomId === null) return;
  const room = rooms.get(ws.roomId);
  if (!room) return;

  room.ready[ws.playerIndex] = true;

  if (room.ready[0] && room.ready[1]) {
    room.matchStarted = true;

    const startBuf = Buffer.alloc(1);
    startBuf[0] = MSG.MATCH_START;

    if (room.players[0] && room.players[0].readyState === WebSocket.OPEN)
      room.players[0].send(startBuf);
    if (room.players[1] && room.players[1].readyState === WebSocket.OPEN)
      room.players[1].send(startBuf);

    console.log(`[Match Start] Room ${ws.roomId}`);

    // ルーム一覧から削除（もう参加不可）
    broadcastRoomList();
  } else {
    relayToOpponent(ws, Buffer.from([MSG.READY]));
  }
}

function relayToOpponent(ws, data) {
  if (ws.roomId === null) {
    console.warn(`[Relay] FAIL: P${ws.playerIndex} has no roomId`);
    return;
  }
  const room = rooms.get(ws.roomId);
  if (!room) {
    console.warn(`[Relay] FAIL: Room ${ws.roomId} not found`);
    return;
  }

  const opponent = room.getOpponent(ws.playerIndex);
  if (opponent && opponent.readyState === WebSocket.OPEN) {
    try {
      // バッファをコピーしてリレー（wsライブラリのバッファ再利用問題を防止）
      const copy = Buffer.from(data);
      opponent.send(copy);

      // INPUT リレー成功ログ（最初の20件）
      if (copy.length > 0 && copy[0] === MSG.INPUT) {
        if (!ws._relayOkCount) ws._relayOkCount = 0;
        ws._relayOkCount++;
        if (ws._relayOkCount <= 20 || ws._relayOkCount % 60 === 0) {
          const frame = copy.length >= 5 ? copy.readInt32LE(1) : '?';
          console.log(`[Relay] OK: P${ws.playerIndex}→P${opponent.playerIndex} frame=${frame} len=${copy.length} total=${ws._relayOkCount}`);
        }
      }
    } catch (err) {
      console.error(`[Relay] SEND ERROR: P${ws.playerIndex}→opponent: ${err.message}`);
    }
  } else {
    // リレー失敗ログ
    if (!ws._relayFailCount) ws._relayFailCount = 0;
    ws._relayFailCount++;
    if (ws._relayFailCount <= 10 || ws._relayFailCount % 60 === 0) {
      console.warn(`[Relay] FAIL: P${ws.playerIndex} → opponent=${opponent ? `state=${opponent.readyState}` : 'null'} room=${ws.roomId} fails=${ws._relayFailCount}`);
    }
  }
}

// =====================================================================
// 切断処理
// =====================================================================

function handleDisconnect(ws) {
  if (ws.roomId !== null) {
    const room = rooms.get(ws.roomId);
    if (room) {
      const opponent = room.getOpponent(ws.playerIndex);
      room.removePlayer(ws);

      // 対戦相手に切断通知
      if (opponent && opponent.readyState === WebSocket.OPEN) {
        const dcBuf = Buffer.from([MSG.DISCONNECT]);
        opponent.send(dcBuf);
        sendLobbyInfo(opponent, "disconnected", "対戦相手が切断しました");

        // 対戦相手をロビーに戻す
        opponent.roomId = null;
        opponent.playerIndex = -1;
        opponent.inLobby = true;
      }

      // 空のルームを削除
      if (room.isEmpty()) {
        rooms.delete(ws.roomId);
        console.log(`[Room] Deleted empty room ${ws.roomId}`);
      }
    }
  }

  // ルーム一覧を更新
  broadcastRoomList();
}

// =====================================================================
// ルーム一覧
// =====================================================================

function getPublicRoomList() {
  const list = [];
  for (const [id, room] of rooms) {
    if (room.isWaiting() && !room.isPrivate) {
      list.push(room.toListEntry());
    }
  }
  // 新しい順にソート
  list.sort((a, b) => b.createdAt - a.createdAt);
  return list;
}

function sendRoomList(ws) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const list = getPublicRoomList();
  const json = JSON.stringify({ rooms: list });
  const payload = Buffer.from(json, "utf8");
  const buf = Buffer.alloc(1 + payload.length);
  buf[0] = MSG.ROOM_LIST;
  payload.copy(buf, 1);
  ws.send(buf);
}

function broadcastRoomList() {
  server.clients.forEach((ws) => {
    if (ws.readyState === WebSocket.OPEN && ws.inLobby) {
      sendRoomList(ws);
    }
  });
}

// 5秒間隔でルーム一覧をブロードキャスト
const roomListInterval = setInterval(() => {
  broadcastRoomList();
}, 5000);

// =====================================================================
// 送信ヘルパー
// =====================================================================

function sendLobbyInfo(ws, status, message) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const json = JSON.stringify({ status, message });
  const payload = Buffer.from(json, "utf8");
  const buf = Buffer.alloc(1 + payload.length);
  buf[0] = MSG.LOBBY_INFO;
  payload.copy(buf, 1);
  ws.send(buf);
}

function sendAssignPlayer(ws, playerIndex, roomId) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const json = JSON.stringify({ playerIndex, roomId });
  const payload = Buffer.from(json, "utf8");
  const buf = Buffer.alloc(1 + payload.length);
  buf[0] = MSG.ASSIGN_PLAYER;
  payload.copy(buf, 1);
  ws.send(buf);
}

function sendRoomCreated(ws, roomId, code) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const json = JSON.stringify({ roomId, code });
  const payload = Buffer.from(json, "utf8");
  const buf = Buffer.alloc(1 + payload.length);
  buf[0] = MSG.ROOM_CREATED;
  payload.copy(buf, 1);
  ws.send(buf);
}

function sendError(ws, message) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const payload = Buffer.from(message, "utf8");
  const buf = Buffer.alloc(1 + payload.length);
  buf[0] = MSG.ERROR;
  payload.copy(buf, 1);
  ws.send(buf);
}

// =====================================================================
// ユーティリティ
// =====================================================================

function generateRoomCode() {
  return String(Math.floor(1000 + Math.random() * 9000));
}

// =====================================================================
// ハートビート（30秒間隔で死活チェック）
// =====================================================================

const heartbeatInterval = setInterval(() => {
  server.clients.forEach((ws) => {
    if (!ws.isAlive) {
      console.log("[Heartbeat] Terminating dead connection");
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.on("close", () => {
  clearInterval(heartbeatInterval);
  clearInterval(roomListInterval);
});

// HTTPサーバー起動
httpServer.listen(PORT, () => {
  console.log(`
╔══════════════════════════════════════════╗
║  Project Inertia — Match Server v2      ║
║  Port: ${PORT}                              ║
║  Features: Room List + Private Codes    ║
║  Health: http://localhost:${PORT}/health    ║
║  Status: Running                        ║
╚══════════════════════════════════════════╝
  `);
  console.log(`[Server] Listening on port ${PORT}`);
});

/* ===== 木棒敲敲乐 · 3D 版游戏逻辑（ES Module + Three.js） ===== */
import * as THREE from 'three';
import { GLTFLoader } from './vendor/GLTFLoader.js';

const $ = (id) => document.getElementById(id);
const arena = $('arena');
const character = $('character');
const canvas = $('scene3d');
const charPhoto = $('charPhoto');
const bat = $('bat');
const effects = $('effects');
const oppCharacter = $('oppCharacter');
const oppPhoto = $('oppPhoto');
const oppBat = $('oppBat');
const oppNameTag = $('oppNameTag');
const vsBadge = $('vsBadge');
const hpFill = $('hpFill');
const hpText = $('hpText');
const scoreText = $('scoreText');
const comboText = $('comboText');
const levelText = $('levelText');
const speedBadge = $('speedBadge');
const photoInput = $('photoInput');
const restoreDefaultBtn = $('restoreDefaultBtn');
const photoStatus = $('photoStatus');
const hpSetupBtn = $('hpSetupBtn');
const hpPanel = $('hpPanel');
const hpCustomInput = $('hpCustomInput');
const hpApplyBtn = $('hpApplyBtn');
const hpSetupStatus = $('hpSetupStatus');
const hpPresetBtns = Array.prototype.slice.call(document.querySelectorAll('.hp-preset'));
const modelSelect = $('modelSelect');
const loadStatus = $('loadStatus');
const fileWarning = $('fileWarning');

/* ---------- 联机 UI 引用 ---------- */
const tabSolo = $('tabSolo');
const tabMulti = $('tabMulti');
const multiPanel = $('multiPanel');
const playerName = $('playerName');
const createRoomBtn = $('createRoomBtn');
const joinCode = $('joinCode');
const joinRoomBtn = $('joinRoomBtn');
const multiStatus = $('multiStatus');
const roomInfo = $('roomInfo');
const roomIdText = $('roomIdText');
const roomPlayers = $('roomPlayers');
const playerListText = $('playerListText');
const copyInviteBtn = $('copyInviteBtn');
const readyBtn = $('readyBtn');
const leaveRoomBtn = $('leaveRoomBtn');
const matchBar = $('matchBar');
const myScoreText = $('myScoreText');
const oppScoreText = $('oppScoreText');
const countdownText = $('countdownText');
const matchTime = $('matchTime');
const resultBanner = $('resultBanner');
const resultText = $('resultText');
const rematchBtn = $('rematchBtn');
const rematchStatus = $('rematchStatus');
const netPublicBtn = $('netPublicBtn');
const netLanBtn = $('netLanBtn');

/* ---------- 全局错误提示：任何脚本异常都显示到页面，避免白屏无提示 ---------- */
window.addEventListener('error', (e) => {
  if (loadStatus && loadStatus.textContent.indexOf('❌') === -1) {
    loadStatus.textContent = '❌ 运行出错，请用 start.bat 打开并按 F5 刷新';
  }
  console.error('[game3d] error', e.message || e.error);
});
window.addEventListener('unhandledrejection', (e) => {
  if (loadStatus) loadStatus.textContent = '❌ 资源加载失败，请用 start.bat 打开';
  console.error('[game3d] unhandled rejection', e.reason);
});

/* ============================================================
   联机对战（SSE + POST）
   ============================================================ */
const net = {
  active: false,
  roomId: null,
  playerId: null,
  phase: 'idle',       // idle/waiting/countdown/playing/finished
  oppScore: 0,
  source: null,
  timer: null,
  lastReported: 0,
  mode: 'public',      // 'public' 公网 MQTT | 'lan' 局域网自建服务器
  isHost: false,       // 公网模式：是否是房主（本地裁决）
  oppPhoto: null,      // 对手上传的照片（dataURL）
  rematch: { host: false, guest: false } // 再来一局双方同意状态
};

/* 公网 MQTT 状态 */
const broker = {
  client: null,
  connected: false,
  topic: null,        // 房间主题前缀
  hostHeartbeat: null,
  seq: 0
};

async function apiPost(path, body) {
  const r = await fetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) });
  return r.json();
}

/* ============================================================
   公网联机（MQTT over WebSocket，公共 broker）
   ============================================================ */
function brokerConnect(cb) {
  const MQTT = (typeof mqtt !== 'undefined' ? mqtt : (window.mqtt || null));
  if (!MQTT) { cb('MQTT 库未加载，请刷新页面重试'); return; }
  if (broker.client) { try { broker.client.end(true); } catch (e) {} }
  broker._downgraded = false;

  let settled = false;
  function done(err) {
    if (settled) return;
    settled = true;
    cb(err || null);
  }

  function wire(client) {
    client.on('connect', () => {
      broker.connected = true;
      done(null);
    });
    client.on('error', (err) => {
      broker.connected = false;
      done('连接失败：' + (err && err.message || '网络错误'));
    });
    client.on('message', (topic, payload) => {
      try { brokerOnMessage(topic, payload.toString()); }
      catch (e) { console.error('broker msg', e); }
    });
  }

  function connectWith(url) {
    const client = MQTT.connect(url, {
      clientId: 'dsh_stick_' + Math.random().toString(16).slice(2, 10),
      clean: true,
      connectTimeout: 8000,
      reconnectPeriod: 3000
    });
    broker.client = client;
    wire(client);
    // 若 10 秒后仍未连上，降级尝试明文
    if (url.indexOf('wss://') === 0) {
      setTimeout(() => {
        if (!broker.connected && !broker._downgraded) {
          broker._downgraded = true;
          try { client.end(true); } catch (e) {}
          connectWith('ws://broker.hivemq.com:8000/mqtt');
        }
      }, 5000);
    }
  }

  setMultiStatus('正在连接公网服务器...');
  connectWith('wss://broker.hivemq.com:8884/mqtt');
}

function brokerSend(msg) {
  if (!broker.client || !broker.connected || !broker.topic) return;
  msg.from = net.playerId; // 标识发送者，接收方用它过滤自己的消息
  msg.seq = ++broker.seq;
  // QoS 1 确保消息至少送达一次（对 join/state 更可靠）
  broker.client.publish(broker.topic, JSON.stringify(msg), { qos: 1 });
}

function brokerRoomTopic(roomId) { return 'dsh/stick/' + roomId; }

function brokerOnMessage(topic, raw) {
  let msg; try { msg = JSON.parse(raw); } catch (e) { return; }
  if (msg.t === 'ping') return;
  if (net.mode !== 'public') return;
  // 过滤自己发的消息（同 topic 上所有人都能收到所有消息）
  if (msg.from && net.playerId && msg.from === net.playerId) return;
  console.log('[消息] 收到', msg.t, 'from=', msg.from, '我是', net.playerId, 'isHost=', net.isHost);

  if (msg.t === 'join') {
    // 房主收到加入请求
    if (!net.isHost || net.phase !== 'waiting') return;
    brokerOnJoin(msg);
  } else if (msg.t === 'state') {
    // 加入者收到房主的 state 广播（房主的消息已用 from 过滤，这里只需处理非 host 端）
    if (net.isHost) return;
    // 收到 state 说明房主已确认，清除 join 重发/超时定时器
    if (broker._joinRetry) { clearTimeout(broker._joinRetry); broker._joinRetry = null; }
    if (broker._joinTimeout) { clearTimeout(broker._joinTimeout); broker._joinTimeout = null; }
    net.oppJoined = true;
    if (net.phase === 'waiting') setMultiStatus('✅ 已加入房间，等待准备...');
    applyNetState(msg.s);
  } else if (msg.t === 'ready') {
    if (net.isHost) brokerOnJoinReady(msg);
  } else if (msg.t === 'hit') {
    if (net.isHost && net.phase === 'playing') brokerOnHit(msg);
  } else if (msg.t === 'hitFx') {
    // 收到对手的击打特效：驱动对手角色 Q 弹 + 木棒
    if (msg.playerId === net.playerId) return;
    net.oppCombo = msg.combo || 0;
    triggerOppHit3d();
    // 照片模式：给照片层播放受击动画（3D 模式无害，照片层不可见）
    oppCharacter.classList.remove('hurt', 'hit-bounce');
    void oppCharacter.offsetWidth;
    oppCharacter.classList.add('hurt', 'hit-bounce');
    clearTimeout(broker._oppHurtTimer);
    broker._oppHurtTimer = setTimeout(() => oppCharacter.classList.remove('hurt', 'hit-bounce'), 460);
    // 对手木棒挥动
    const sMs = Math.max(90, Math.min(260, msg.swingMs || 200));
    oppBat.style.setProperty('--swing', sMs + 'ms');
    oppBat.classList.remove('swing');
    void oppBat.offsetWidth;
    oppBat.classList.add('swing');
  } else if (msg.t === 'koFx') {
    if (msg.playerId === net.playerId) return;
    net.oppKo = true;
    oppKoAnim = 0.001;
    oppCharacter.classList.remove('hit-bounce');
    oppCharacter.classList.add('ko');
  } else if (msg.t === 'model') {
    // 对手切换了模型
    if (msg.playerId === net.playerId) return;
    net.oppModel = msg.model;
    console.log('[对手场景] 收到对手模型切换:', msg.model);
    loadOppModel(msg.model);
    // 房主收到后重新广播，确保状态同步
    if (net.isHost) brokerBroadcastState(true);
  } else if (msg.t === 'photo') {
    // 对手上传/清除了照片
    if (msg.playerId === net.playerId) return;
    net.oppPhoto = msg.photo || null;
    console.log('[对手场景] 收到对手照片:', net.oppPhoto ? '有' : '清除');
    applyOppPhoto();
  } else if (msg.t === 'rematch') {
    // 对手同意再来一局（只在 finished 阶段接受）
    if (msg.playerId === net.playerId) return;
    if (net.phase !== 'finished') return;
    const other = net.isHost ? 'guest' : 'host';
    net.rematch[other] = true;
    console.log('[重开] 收到对手同意, rematch=', JSON.stringify(net.rematch));
    if (net.isHost) {
      // 房主汇总状态：双方都同意则开下一局
      brokerBroadcastState(true);
      if (net.rematch.host && net.rematch.guest) startRematch();
    }
  } else if (msg.t === 'leave') {
    if (net.isHost) {
      // 对手离开：重置房间回到等待
      net.oppName = '等待加入...';
      net.oppPlayerId = 'opp';
      net.oppReady = false;
      net.oppJoined = false;
      net.oppScore = 0;
      // 对手离开：作废重开请求，避免卡在"等待对手同意"
      net.rematch = { host: false, guest: false };
      if (net.phase === 'playing' || net.phase === 'countdown' || net.phase === 'finished') {
        net.phase = 'waiting';
        net.ready = false;
        score = 0; hp = maxHp;
      }
      brokerBroadcastState(true);
    }
  }
}

/* 房主：处理加入者加入 */
function brokerOnJoin(msg) {
  const oppName = msg.name || '对手';
  net.oppName = oppName;
  net.oppPlayerId = msg.playerId;
  net.oppJoined = true;
  setMultiStatus('👋 ' + oppName + ' 已加入房间');
  brokerBroadcastState(true);
}

function brokerOnJoinReady(msg) {
  console.log('[准备] 房主收到对手 ready, net.phase=', net.phase, 'net.ready=', net.ready);
  if (net.phase !== 'waiting') return;
  net.oppReady = true;
  // 双方 ready 则进入倒计时
  if (net.ready) {
    console.log('[准备] 双方都 ready，进入倒计时');
    net.phase = 'countdown';
    net.countdownEndsAt = Date.now() + 3000;
    net.matchStartAt = 0; net.matchEndAt = 0;
    brokerBroadcastState(true);
    setTimeout(() => { if (net.phase === 'countdown') brokerStartPlaying(); }, 3000);
  }
}

function brokerOnHit(msg) {
  // 房主收到加入者的 hit，结算并广播
  if (msg.playerId === net.playerId) return;
  const dmg = Math.min(1000, Math.max(0, Number(msg.dmg) || 0));
  net.oppScore = (net.oppScore || 0) + dmg;
  brokerBroadcastState();
}

/* 房主：双方同意后重开一局（重置状态并进入倒计时） */
function startRematch() {
  console.log('[重开] 双方同意，开始下一局');
  net.phase = 'countdown';
  net.countdownEndsAt = Date.now() + 3000;
  net.matchStartAt = 0; net.matchEndAt = 0;
  score = 0; hp = maxHp; combo = 0;
  net.oppScore = 0; net.oppCombo = 0; net.oppKo = false;
  net.rematch = { host: false, guest: false };
  ko = false; koAnim = 0;
  character.classList.remove('hurt', 'hit-bounce', 'ko');
  hideSplitView();
  brokerBroadcastState(true);
  setTimeout(() => { if (net.phase === 'countdown') brokerStartPlaying(); }, 3000);
}

/* 房主：进入 playing 并启动 30 秒结算定时器 */
function brokerStartPlaying() {
  console.log('[开始] brokerStartPlaying 调用');
  net.phase = 'playing';
  net.matchStartAt = Date.now();
  net.matchEndAt = net.matchStartAt + 30000;
  net.oppScore = net.oppScore || 0;
  score = 0; hp = maxHp; combo = 0;
  ko = false; koAnim = 0;
  net.oppCombo = 0;
  net.oppKo = false;
  character.classList.remove('hurt', 'hit-bounce', 'ko');
  showSplitView();
  brokerBroadcastState(true);
  clearTimeout(broker._endTimer);
  broker._endTimer = setTimeout(() => {
    if (net.phase !== 'playing') return;
    net.phase = 'finished';
    net.winner = score > net.oppScore ? net.playerId : (net.oppScore > score ? net.oppPlayerId : 'draw');
    brokerBroadcastState(true);
  }, 30000);
}

/* 构造当前房间状态（房主与加入者共用此结构） */
function buildNetState() {
  return {
    id: net.roomId,
    phase: net.phase,
    maxHp: maxHp,
    durationMs: 30000,
    countdownEndsAt: net.countdownEndsAt || 0,
    startedAt: net.matchStartAt || 0,
    endsAt: net.matchEndAt || 0,
    rematch: net.rematch || { host: false, guest: false },
    players: [
      { id: net.playerId, name: playerName.value || '房主', score: score, hp: hp, combo: combo, model: modelSelect.value, ready: !!net.ready, connected: true },
      { id: net.oppPlayerId || 'opp', name: net.oppName || '等待加入...', score: net.oppScore || 0, hp: maxHp, combo: net.oppCombo || 0, model: net.oppModel || 'robot', ready: !!net.oppReady, connected: !!net.oppJoined }
    ],
    winner: net.winner || null
  };
}

/* 显示分屏（联机 playing 时） */
function showSplitView() {
  console.log('[分屏] showSplitView 调用, oppName=', net.oppName);
  arena.classList.add('split');
  oppCharacter.classList.remove('hidden');
  oppBat.classList.remove('hidden');
  oppNameTag.textContent = net.oppName || '对手';
  // 对手模型放进主场景并显示，左右摆放（对手用照片时不显示 3D 模型）
  oppModelRoot.visible = !net.oppPhoto;
  oppModelRoot.position.x = 1.05;   // 对手在右侧
  modelRoot.position.x = -1.05;     // 自己在左侧
  // 相机拉远以容纳两个角色
  camera.position.z = 5.0;
  camera.updateProjectionMatrix();
  applyOppPhoto();
  if (!oppModelReady && !net.oppPhoto) loadOppModel(net.oppModel || 'robot');
}
function hideSplitView() {
  arena.classList.remove('split');
  oppCharacter.classList.add('hidden');
  oppBat.classList.add('hidden');
  // 隐藏对手模型，恢复单人视图
  oppModelRoot.visible = false;
  modelRoot.position.x = 0;
  camera.position.z = 3.6;
  camera.updateProjectionMatrix();
}

/* 房主：广播状态给加入者，同时更新自己界面（高频调用时节流合并） */
function brokerBroadcastState(immediate) {
  const s = buildNetState();
  applyNetState(s); // 房主本地始终立即更新界面
  if (immediate) {
    if (broker._stateTimer) { clearTimeout(broker._stateTimer); broker._stateTimer = null; }
    brokerSend({ t: 'state', s });
    return;
  }
  // 节流：80ms 内的多次更新合并为一次广播，避免高频 hit 阻塞 hitFx
  if (broker._stateTimer) return;
  broker._stateTimer = setTimeout(() => {
    broker._stateTimer = null;
    brokerSend({ t: 'state', s: buildNetState() });
  }, 80);
}

function brokerCreateRoom() {
  const name = (playerName.value || '房主').trim().slice(0, 12) || '房主';
  const roomId = (joinCode.value || '').trim().toUpperCase() || randomRoomId();
  net.active = true;
  net.roomId = roomId;
  net.playerId = 'host_' + Math.random().toString(16).slice(2, 10);
  net.isHost = true;
  net.phase = 'waiting';
  net.ready = false;
  net.oppReady = false;
  net.oppScore = 0;
  net.oppName = '等待加入...';
  net.oppPlayerId = 'opp';
  net.oppJoined = false;
  score = 0; hp = maxHp;
  broker.topic = brokerRoomTopic(roomId);
  setMultiStatus('正在创建房间...');
  broker.client.subscribe(broker.topic, { qos: 1 }, (err) => {
    if (err) { setMultiStatus('订阅失败：' + err.message); return; }
    joinCode.value = roomId;
    roomInfo.classList.remove('hidden');
    matchBar.classList.remove('hidden');
    setMultiStatus('✅ 房间已创建，把房间号 ' + roomId + ' 告诉对手');
    brokerBroadcastState(true); // 显示 1/2 玩家，等待对手
    // 主动把自己的照片同步给对手（照片不放在 state 里，避免高频 hit 时大图阻塞）
    if (photoDataUrl) brokerSend({ t: 'photo', playerId: net.playerId, photo: photoDataUrl });
  });
}

function brokerJoinRoom() {
  const name = (playerName.value || '玩家').trim().slice(0, 12) || '玩家';
  const roomId = (joinCode.value || '').trim().toUpperCase();
  if (roomId.length !== 4) { setMultiStatus('请输入 4 位房间号'); return; }
  net.active = true;
  net.roomId = roomId;
  net.playerId = 'guest_' + Math.random().toString(16).slice(2, 10);
  net.isHost = false;
  net.phase = 'waiting';
  net.oppJoined = false;
  net.oppName = null;
  broker.topic = brokerRoomTopic(roomId);
  setMultiStatus('正在加入房间 ' + roomId + '...');
  broker.client.subscribe(broker.topic, { qos: 1 }, (err) => {
    if (err) { setMultiStatus('订阅失败：' + err.message); return; }
    roomInfo.classList.remove('hidden');
    matchBar.classList.remove('hidden');
    // 发 join（QoS 1），并重发最多 3 次直到收到房主 state
    let attempts = 0;
    const sendJoin = () => {
      attempts++;
      brokerSend({ t: 'join', name, playerId: net.playerId });
      // 同步自己的照片给房主
      if (photoDataUrl) brokerSend({ t: 'photo', playerId: net.playerId, photo: photoDataUrl });
      setMultiStatus('已发送加入请求(' + attempts + '/3)，等待房主确认...');
      if (attempts < 3) {
        broker._joinRetry = setTimeout(() => {
          // 若还没收到 state（仍在 waiting 且无对手信息），重发
          if (net.phase === 'waiting' && !net.oppName) sendJoin();
        }, 1200);
      } else {
        broker._joinTimeout = setTimeout(() => {
          if (net.phase === 'waiting' && !net.oppName) {
            setMultiStatus('❌ 加入超时：请确认房主已创建房间且房间号正确');
          }
        }, 3000);
      }
    };
    sendJoin();
  });
}

function randomRoomId() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s = ''; for (let i = 0; i < 4; i++) s += chars[Math.floor(Math.random() * chars.length)];
  return s;
}

function setMultiStatus(text) { if (multiStatus) multiStatus.textContent = text; }

function applyNetState(s) {
  if (!net.active) return;
  net.phase = s.phase;
  const me = s.players.find(p => p.id === net.playerId);
  const opp = s.players.find(p => p.id !== net.playerId);
  roomIdText.textContent = s.id;
  // 玩家数按实际连接的玩家计（对手未加入时显示 1/2）
  const connectedCount = s.players.filter(p => p.connected).length;
  roomPlayers.textContent = connectedCount + '/2';
  playerListText.textContent = s.players.map(p =>
    p.name + (p.ready ? ' ✅' : '') + (p.connected ? '' : '')
  ).join('　VS　') || '等待玩家...';
  readyBtn.classList.toggle('hidden', s.phase !== 'waiting' || (me && me.ready));
  if (me) { score = me.score; hp = me.hp; updateHud(); }
  net.oppScore = opp ? opp.score : 0;
  if (opp) {
    net.oppCombo = opp.combo || 0;
    net.oppName = opp.name || '对手';
    net.oppModel = opp.model || 'robot';
    // 照片通过独立的 photo 消息同步（不放 state，避免大图阻塞高频 hitFx）
    // 对手模型变化时同步加载（仅在当前模型 key 真的不同时才加载）
    if (net.oppModel && !net.oppPhoto && !broker._loadingModel && (!oppCurrentModel || oppCurrentModel._key !== net.oppModel)) {
      loadOppModel(net.oppModel);
    }
  }
  oppScoreText.textContent = net.oppScore;
  myScoreText.textContent = score;

  if (s.phase === 'waiting') {
    hideSplitView();
    matchBar.classList.remove('hidden');
    const oppIn = opp && opp.connected;
    countdownText.textContent = !oppIn ? '等待玩家加入...'
      : (me && me.ready ? '等待对手准备...' : '点击准备开始');
    matchTime.textContent = '30s';
    resultBanner.classList.add('hidden');
  } else if (s.phase === 'countdown') {
    hideSplitView();
    matchBar.classList.remove('hidden');
    resultBanner.classList.add('hidden');
    updateCountdown(s.countdownEndsAt);
    if (net.timer) clearInterval(net.timer);
    net.timer = setInterval(() => updateCountdown(s.countdownEndsAt), 100);
  } else if (s.phase === 'playing') {
    matchBar.classList.remove('hidden');
    resultBanner.classList.add('hidden');
    // 联机开局：确保角色站立、可再次受击 + 显示分屏
    ko = false;
    character.classList.remove('hurt', 'hit-bounce', 'ko');
    koAnim = 0;
    showSplitView();
    if (net.timer) clearInterval(net.timer);
    net.timer = setInterval(() => updateMatchTime(s.endsAt), 100);
    updateMatchTime(s.endsAt);
  } else if (s.phase === 'finished') {
    matchBar.classList.add('hidden');
    hideSplitView();
    if (net.timer) clearInterval(net.timer);
    let text, win = s.winner;
    if (win === 'draw') text = '🤝 平局！';
    else if (win === net.playerId) text = '🏆 你赢了！';
    else if (!win) text = '💀 对手掉线，本局无效';
    else text = '💀 你输了！';
    resultText.textContent = text;
    resultBanner.classList.remove('hidden');
    // 同步重开同意状态并更新按钮
    if (s.rematch) net.rematch = s.rematch;
    const mine = net.isHost ? net.rematch.host : net.rematch.guest;
    const other = net.isHost ? net.rematch.guest : net.rematch.host;
    if (mine && other) {
      rematchBtn.textContent = '⏳ 即将开始...';
      rematchBtn.disabled = true;
      rematchStatus.textContent = '双方已同意，准备开始！';
    } else if (mine) {
      rematchBtn.textContent = '⏳ 等待对手同意';
      rematchBtn.disabled = true;
      rematchStatus.textContent = '你已同意，等待对手确认...';
    } else if (other) {
      rematchBtn.textContent = '✅ 同意再来一局';
      rematchBtn.disabled = false;
      rematchStatus.textContent = '对手想再来一局，点我同意';
    } else {
      rematchBtn.textContent = '🔄 再来一局';
      rematchBtn.disabled = false;
      rematchStatus.textContent = '';
    }
  }
}

function updateCountdown(endsAt) {
  const left = Math.max(0, endsAt - Date.now());
  countdownText.textContent = left > 0 ? Math.ceil(left / 1000) : 'GO!';
}
function updateMatchTime(endsAt) {
  const left = Math.max(0, endsAt - Date.now());
  matchTime.textContent = Math.ceil(left / 1000) + 's';
  if (left <= 0) { if (net.timer) clearInterval(net.timer); }
}

function connectSSE() {
  if (net.source) net.source.close();
  const url = '/events?roomId=' + encodeURIComponent(net.roomId) + '&playerId=' + encodeURIComponent(net.playerId);
  const src = new EventSource(url);
  net.source = src;
  src.onmessage = (e) => {
    try { applyNetState(JSON.parse(e.data)); }
    catch (err) { console.error('SSE state parse', err); }
  };
  src.onerror = () => { setMultiStatus('⚠️ 连接中断，正在重连...'); };
}

async function enterRoom(roomId, playerId) {
  net.active = true;
  net.roomId = roomId;
  net.playerId = playerId;
  maxHp = 1000;
  hp = maxHp;
  score = 0;
  combo = 0;
  ko = false;
  koAnim = 0;
  character.classList.remove('ko', 'hurt', 'hit-bounce');
  updateHud();
  roomInfo.classList.remove('hidden');
  matchBar.classList.remove('hidden');
  setMultiStatus('已进入房间 ' + roomId + '，点击准备开始');
  connectSSE();
}

/* 联机方式切换 */
netPublicBtn.addEventListener('click', () => {
  if (net.active) leaveRoom(true);
  net.mode = 'public';
  netPublicBtn.classList.add('active'); netLanBtn.classList.remove('active');
  setMultiStatus('公网对战无需服务器：两人输入相同的 4 位房间号即可开打。');
});
netLanBtn.addEventListener('click', () => {
  if (net.active) leaveRoom(true);
  net.mode = 'lan';
  netLanBtn.classList.add('active'); netPublicBtn.classList.remove('active');
  setMultiStatus('局域网模式：房主用 node serve.js 启动服务器，另一台访问其局域网地址。');
});

/* 模式切换 */
tabSolo.addEventListener('click', () => {
  if (net.active) leaveRoom(true);
  tabSolo.classList.add('active'); tabMulti.classList.remove('active');
  multiPanel.classList.add('hidden');
});
tabMulti.addEventListener('click', () => {
  tabMulti.classList.add('active'); tabSolo.classList.remove('active');
  multiPanel.classList.remove('hidden');
  if (!net.active) {
    setMultiStatus(net.mode === 'public'
      ? '公网对战无需服务器：两人输入相同的 4 位房间号即可开打。'
      : '局域网模式：房主用 node serve.js 启动服务器，另一台访问其局域网地址。');
  }
});

createRoomBtn.addEventListener('click', async () => {
  if (net.mode === 'public') {
    brokerConnect((err) => {
      if (err) { setMultiStatus(err); return; }
      brokerCreateRoom();
    });
    return;
  }
  try {
    const name = (playerName.value || '玩家').trim().slice(0, 12) || '玩家';
    const r = await apiPost('/api/room/create', { name });
    if (!r.ok) { setMultiStatus('创建失败：' + r.reason); return; }
    await enterRoom(r.roomId, r.playerId);
  } catch (e) { setMultiStatus('无法连接服务器：请用 node serve.js 启动（Python 不支持联机）'); }
});
joinRoomBtn.addEventListener('click', async () => {
  if (net.mode === 'public') {
    brokerConnect((err) => {
      if (err) { setMultiStatus(err); return; }
      brokerJoinRoom();
    });
    return;
  }
  try {
    const code = (joinCode.value || '').trim().toUpperCase();
    if (code.length !== 4) { setMultiStatus('请输入 4 位房间号'); return; }
    const name = (playerName.value || '玩家').trim().slice(0, 12) || '玩家';
    const r = await apiPost('/api/room/join', { roomId: code, name });
    if (!r.ok) { setMultiStatus('加入失败：' + r.reason); return; }
    joinCode.value = code;
    await enterRoom(r.roomId, r.playerId);
  } catch (e) { setMultiStatus('无法连接服务器：请用 node serve.js 启动（Python 不支持联机）'); }
});
readyBtn.addEventListener('click', async () => {
  if (net.mode === 'public') {
    console.log('[准备] 点击准备, isHost=', net.isHost, 'roomId=', net.roomId);
    net.ready = true;
    setMultiStatus('已准备，等待对手...');
    brokerSend({ t: 'ready', playerId: net.playerId, name: playerName.value });
    if (net.isHost && net.oppReady) {
      console.log('[准备] 房主且对手已 ready，进入倒计时');
      // 房主：对手已 ready，进入倒计时
      net.phase = 'countdown';
      net.countdownEndsAt = Date.now() + 3000;
      brokerBroadcastState(true);
      setTimeout(() => { if (net.phase === 'countdown') brokerStartPlaying(); }, 3000);
    }
    return;
  }
  try {
    const r = await apiPost('/api/ready', { roomId: net.roomId, playerId: net.playerId });
    if (!r.ok) setMultiStatus('准备失败：' + r.reason);
    else setMultiStatus('已准备，等待对手...');
  } catch (e) { setMultiStatus('连接失败'); }
});
/* 再来一局：记录自己同意并广播 */
rematchBtn.addEventListener('click', () => {
  if (!net.active || net.mode !== 'public' || net.phase !== 'finished') return;
  const mine = net.isHost ? 'host' : 'guest';
  if (net.rematch[mine]) return;
  net.rematch[mine] = true;
  console.log('[重开] 我同意再来一局, rematch=', JSON.stringify(net.rematch));
  brokerSend({ t: 'rematch', playerId: net.playerId, agree: true });
  // 更新按钮
  rematchBtn.textContent = '⏳ 等待对手同意';
  rematchBtn.disabled = true;
  rematchStatus.textContent = '你已同意，等待对手确认...';
  // 房主自检：若双方都同意直接开
  if (net.isHost && net.rematch.host && net.rematch.guest) startRematch();
});

copyInviteBtn.addEventListener('click', async () => {
  const url = location.href.replace(/game\.html.*/, 'game.html?join=' + net.roomId);
  try { await navigator.clipboard.writeText(url); multiStatus.textContent = '邀请链接已复制：' + url; }
  catch (e) { multiStatus.textContent = '邀请链接：' + url; }
});
function leaveRoom(silent) {
  if (net.source) { net.source.close(); net.source = null; }
  if (net.timer) { clearInterval(net.timer); net.timer = null; }
  if (broker._joinRetry) { clearTimeout(broker._joinRetry); broker._joinRetry = null; }
  if (broker._joinTimeout) { clearTimeout(broker._joinTimeout); broker._joinTimeout = null; }
  if (net.active && net.roomId && net.playerId && !silent) {
    if (net.mode === 'lan') apiPost('/api/leave', { roomId: net.roomId, playerId: net.playerId }).catch(() => {});
    else brokerSend({ t: 'leave', playerId: net.playerId });
  }
  if (broker.client && broker.topic) {
    try { broker.client.unsubscribe(broker.topic); } catch (e) {}
  }
  net.active = false; net.phase = 'idle'; net.roomId = null; net.playerId = null;
  net.isHost = false; net.ready = false; net.oppReady = false; net.oppScore = 0; net.winner = null;
  net.oppJoined = false; net.oppName = null;
  net.oppCombo = 0; net.oppKo = false; net.oppModel = null;
  net.oppPhoto = null;
  net.rematch = { host: false, guest: false };
  oppPhoto.removeAttribute('src');
  oppCharacter.classList.remove('mode-photo');
  hideSplitView();
  broker.topic = null;
  roomInfo.classList.add('hidden');
  matchBar.classList.add('hidden');
  resultBanner.classList.add('hidden');
  if (!silent) setMultiStatus('已离开房间');
}
leaveRoomBtn.addEventListener('click', () => leaveRoom(false));

/* URL 自动加入：?join=ROOM */
try {
  const joinParam = new URL(location.href).searchParams.get('join');
  if (joinParam && /^[A-Z0-9]{4}$/.test(joinParam.toUpperCase())) joinCode.value = joinParam.toUpperCase();
} catch (e) {}

/* ---------- 照片自定义 ---------- */
const PHOTO_KEY = 'stick_photo';
let photoDataUrl = null;

/* ---------- 游戏状态 ---------- */
let maxHp = 1000;
let hp = maxHp;
let score = 0;
let combo = 0;
let lastHitAt = 0;
let comboTimer = null;
let hurtTimer = null;
let ko = false;
let intervals = [];
let lastClickAt = 0;

function clickInterval() {
  if (intervals.length === 0) return 600;
  const avg = intervals.reduce((a, b) => a + b, 0) / intervals.length;
  return Math.max(90, Math.min(600, avg));
}

function comboLevel(c) {
  if (c >= 30) return { name: '狂暴战神', mult: 3 };
  if (c >= 20) return { name: '无影手', mult: 2.5 };
  if (c >= 12) return { name: '疯狂输出', mult: 2 };
  if (c >= 6)  return { name: '渐入佳境', mult: 1.5 };
  if (c >= 3)  return { name: '小有气势', mult: 1.2 };
  return { name: '菜鸟', mult: 1 };
}

function updateHud() {
  hpFill.style.width = Math.max(0, hp / maxHp * 100) + '%';
  hpFill.classList.toggle('low', hp <= maxHp * 0.3);
  hpText.textContent = Math.max(0, hp) + ' / ' + maxHp;
  scoreText.textContent = score;
  comboText.textContent = 'x' + combo;
  levelText.textContent = comboLevel(combo).name;
  speedBadge.textContent = '攻击间隔：' + Math.round(clickInterval()) + 'ms · 伤害倍率 x' + comboLevel(combo).mult;
}

/* ---------- 音效 ---------- */
function playSound(freq, dur, type) {
  try {
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if (!Ctx) return;
    playSound.ctx = playSound.ctx || new Ctx();
    const ctx = playSound.ctx;
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = type || 'sine';
    osc.frequency.setValueAtTime(freq, ctx.currentTime);
    osc.frequency.exponentialRampToValueAtTime(freq * 0.5, ctx.currentTime + dur);
    gain.gain.setValueAtTime(0.05, ctx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.0001, ctx.currentTime + dur);
    osc.connect(gain).connect(ctx.destination);
    osc.start();
    osc.stop(ctx.currentTime + dur);
  } catch (e) { /* 静默降级 */ }
}

/* ---------- 伤害飘字 ---------- */
function spawnDamage(dmg, crit) {
  const el = document.createElement('div');
  el.className = 'dmg' + (crit ? ' crit' : '');
  el.textContent = crit ? '-' + dmg + ' 💥' : '-' + dmg;
  el.style.left = (50 + (Math.random() * 16 - 8)) + '%';
  el.style.top = (28 + Math.random() * 10) + '%';
  effects.appendChild(el);
  setTimeout(() => el.remove(), 850);
  for (let i = 0; i < 6; i++) {
    const s = document.createElement('div');
    s.className = 'spark';
    s.style.left = (50 + (Math.random() * 10 - 5)) + '%';
    s.style.top = (34 + Math.random() * 10) + '%';
    s.style.setProperty('--sx', (Math.random() * 120 - 60) + 'px');
    s.style.setProperty('--sy', (Math.random() * 120 - 60) + 'px');
    effects.appendChild(s);
    setTimeout(() => s.remove(), 550);
  }
}

/* ============================================================
   Three.js 3D 场景
   ============================================================ */
let renderer, scene, camera, loader;
let modelRoot = new THREE.Group();     // 承载当前模型（统一变换）
let currentModel = null;               // 当前 gltf.scene
let morphMeshes = [];                  // 含 morph target 的网格集合
let hitPulse = 0;                      // 受击脉冲 0..1（渲染循环衰减）
let facePulse = 0;                     // 表情脉冲 0..1
let koAnim = 0;                        // KO 倒地进度 0..1
let modelReady = false;
const clock = new THREE.Clock();

/* 对手模型（放在主场景内，与自己的模型同一渲染器，分屏时左右摆放） */
let oppModelRoot = new THREE.Group();
let oppCurrentModel = null;
let oppMorphMeshes = [];
let oppHitPulse = 0, oppFacePulse = 0, oppKoAnim = 0;
let oppModelReady = false;

const MODEL_PATHS = {
  robot:     './models/robot.glb',
  astronaut: './models/astronaut.glb',
  soldier:   './models/soldier.glb'
};

function initScene() {
  if (location.protocol === 'file:') {
    fileWarning.classList.remove('hidden');
    loadStatus.textContent = '需用 HTTP 打开';
    return false;
  }
  try {
    renderer = new THREE.WebGLRenderer({ canvas, alpha: true, antialias: true });
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    renderer.shadowMap.enabled = false;
    renderer.outputColorSpace = THREE.SRGBColorSpace;
  } catch (e) {
    loadStatus.textContent = 'WebGL 不可用';
    return false;
  }

  scene = new THREE.Scene();
  camera = new THREE.PerspectiveCamera(38, 1, 0.1, 100);
  camera.position.set(0, 0.2, 3.6);
  camera.lookAt(0, 0, 0);

  scene.add(new THREE.AmbientLight(0xffffff, 1.6));
  const key = new THREE.DirectionalLight(0xffffff, 2.2);
  key.position.set(2, 4, 5);
  scene.add(key);
  const fill = new THREE.DirectionalLight(0xb9a5ff, 1.1);
  fill.position.set(-3, 1, 2);
  scene.add(fill);

  scene.add(modelRoot);
  scene.add(oppModelRoot);   // 对手模型也放在主场景，默认隐藏（靠可见性开关）
  oppModelRoot.visible = false;
  loader = new GLTFLoader();
  resize();
  window.addEventListener('resize', resize);
  animate();
  return true;
}

function resize() {
  if (!renderer) return;
  const w = canvas.clientWidth || 260;
  const h = canvas.clientHeight || 340;
  renderer.setSize(w, h, false);
  camera.aspect = w / h;
  camera.updateProjectionMatrix();
}

/* 清理旧模型资源，避免切换时显存泄漏 */
function disposeModel(obj) {
  obj.traverse((child) => {
    if (child.geometry) child.geometry.dispose();
    const mats = child.material ? (Array.isArray(child.material) ? child.material : [child.material]) : [];
    mats.forEach((m) => {
      if (m.map) m.map.dispose();
      if (m.normalMap) m.normalMap.dispose();
      if (m.emissiveMap) m.emissiveMap.dispose();
      m.dispose();
    });
  });
}

/* 载入模型并自动缩放居中到画面 */
function loadModel(key) {
  if (!loader) return;
  const path = MODEL_PATHS[key];
  if (!path) return;
  loadStatus.textContent = '加载中...';
  loader.load(path, (gltf) => {
    // 移除旧模型
    if (currentModel) {
      modelRoot.remove(currentModel);
      disposeModel(currentModel);
    }
    currentModel = gltf.scene;
    morphMeshes = [];
    currentModel.traverse((child) => {
      if (child.isMesh) {
        child.frustumCulled = false;
        if (child.morphTargetInfluences && child.morphTargetDictionary) morphMeshes.push(child);
      }
    });

    // 自动缩放居中：基于包围盒
    const box = new THREE.Box3().setFromObject(currentModel);
    const size = new THREE.Vector3();
    const center = new THREE.Vector3();
    box.getSize(size);
    box.getCenter(center);
    const maxDim = Math.max(size.x, size.y, size.z) || 1;
    const targetSize = 1.9;
    const scale = targetSize / maxDim;
    currentModel.scale.setScalar(scale);
    // 居中（考虑缩放）
    currentModel.position.set(-center.x * scale, -center.y * scale, -center.z * scale);

    modelRoot.add(currentModel);
    modelReady = true;
    hitPulse = 0; facePulse = 0; koAnim = 0;
    loadStatus.textContent = '✅ 已加载';
    setTimeout(() => { if (loadStatus.textContent === '✅ 已加载') loadStatus.textContent = ''; }, 2000);
  }, undefined, (err) => {
    loadStatus.textContent = '❌ 模型加载失败，请用 start.bat 打开';
    console.error('模型加载失败', path, err);
  });
}

/* 表情：RobotExpressive 的 Angry/Surprised/Sad */
function setFace(name, value) {
  morphMeshes.forEach((m) => {
    const dict = m.morphTargetDictionary;
    const idx = dict[name];
    if (idx !== undefined && m.morphTargetInfluences) m.morphTargetInfluences[idx] = value;
  });
}
function clearFaces() {
  morphMeshes.forEach((m) => {
    if (m.morphTargetInfluences) m.morphTargetInfluences.fill(0);
  });
}

/* 对手表情 */
function setOppFace(name, value) {
  oppMorphMeshes.forEach((m) => {
    const dict = m.morphTargetDictionary;
    const idx = dict[name];
    if (idx !== undefined && m.morphTargetInfluences) m.morphTargetInfluences[idx] = value;
  });
}
function clearOppFaces() {
  oppMorphMeshes.forEach((m) => {
    if (m.morphTargetInfluences) m.morphTargetInfluences.fill(0);
  });
}

/* 初始化对手模型（复用主场景渲染器，避免第二 WebGL 上下文问题） */
function initOppScene() {
  console.log('[对手场景] initOppScene（主场景内方案）, loader=', !!loader);
  if (!oppModelReady) {
    loadOppModel('robot');
  }
}

/* 加载对手模型（放进主场景，与自己的模型同一渲染器） */
function loadOppModel(key) {
  if (!loader) return;
  const path = MODEL_PATHS[key];
  if (!path) return;
  // 已是当前模型或正在加载，不重复
  if (oppCurrentModel && oppCurrentModel._key === key) return;
  if (broker._loadingModel === key) return;
  broker._loadingModel = key;
  console.log('[对手场景] 开始加载模型:', key);
  loader.load(path, (gltf) => {
    if (oppCurrentModel) {
      oppModelRoot.remove(oppCurrentModel);
      disposeModel(oppCurrentModel);
    }
    oppCurrentModel = gltf.scene;
    oppCurrentModel._key = key;
    oppMorphMeshes = [];
    oppCurrentModel.traverse((child) => {
      if (child.isMesh) {
        child.frustumCulled = false;
        if (child.morphTargetInfluences && child.morphTargetDictionary) oppMorphMeshes.push(child);
      }
    });
    const box = new THREE.Box3().setFromObject(oppCurrentModel);
    const size = new THREE.Vector3();
    const center = new THREE.Vector3();
    box.getSize(size);
    box.getCenter(center);
    const maxDim = Math.max(size.x, size.y, size.z) || 1;
    const scale = 1.9 / maxDim;
    oppCurrentModel.scale.setScalar(scale);
    oppCurrentModel.position.set(-center.x * scale, -center.y * scale, -center.z * scale);
    oppModelRoot.add(oppCurrentModel);
    oppModelReady = true;
    oppHitPulse = 0; oppFacePulse = 0; oppKoAnim = 0;
    console.log('[对手场景] 模型加载成功:', key, '| scale=', scale.toFixed(3),
      '| boxSize=', size.x.toFixed(2), size.y.toFixed(2), size.z.toFixed(2));
    broker._loadingModel = null;
  }, undefined, (err) => {
    console.error('[对手场景] 模型加载失败', key, err);
    broker._loadingModel = null;
  });
}

/* 对手受击触发（由收到的 hitFx 事件驱动） */
function triggerOppHit3d() {
  oppHitPulse = 1;
  oppFacePulse = 1;
}

/* 渲染循环：受击脉冲、高连击摇晃、KO 倒地 */
function animate() {
  requestAnimationFrame(animate);
  const dt = Math.min(clock.getDelta(), 0.05);
  const t = clock.elapsedTime;

  if (modelReady && currentModel) {
    // 自己模型基础 x 位置：分屏时 -1.05，单人 0
    const myBaseX = net.active && net.phase === 'playing' ? -1.05 : 0;
    // 受击脉冲：缩放弹跳 + 后仰抖动
    if (hitPulse > 0) {
      hitPulse = Math.max(0, hitPulse - dt * 2.6);
      const p = hitPulse;
      const squash = 1 + Math.sin(p * Math.PI) * 0.16;
      modelRoot.scale.set(1 / Math.sqrt(squash), squash, 1 / Math.sqrt(squash));
      modelRoot.rotation.z = -p * 0.16;
      modelRoot.position.x = myBaseX + p * 0.12;
    } else {
      modelRoot.scale.set(1, 1, 1);
      modelRoot.rotation.z = 0;
      modelRoot.position.x = myBaseX;
    }

    // 高连击：持续左右摇晃
    if (combo >= 12 && !ko) {
      modelRoot.rotation.z += Math.sin(t * 18) * 0.06;
    }

    // 表情脉冲：受击瞬间惊讶脸，渐隐
    if (facePulse > 0) {
      facePulse = Math.max(0, facePulse - dt * 2.2);
      setFace('Surprised', facePulse);
      setFace('Angry', facePulse * 0.5);
      if (facePulse === 0) clearFaces();
    }

    // KO 倒地：旋转 + 下沉
    if (koAnim > 0) {
      koAnim = Math.min(1, koAnim + dt * 2);
      const e = 1 - Math.pow(1 - koAnim, 3);
      modelRoot.rotation.z = -e * 1.2;
      modelRoot.position.y = -e * 0.5;
    } else if (!ko) {
      modelRoot.position.y = 0;
    }
  }

  // 对手模型动画（主场景内，分屏时可见）
  if (oppModelReady && oppCurrentModel && oppModelRoot.visible) {
    if (!window._oppAnimLogged) { window._oppAnimLogged = true; console.log('[动画] 对手动画循环就绪, hitPulse初值=', oppHitPulse); }
    const oppBaseX = 1.05;
    if (oppHitPulse > 0) {
      oppHitPulse = Math.max(0, oppHitPulse - dt * 2.6);
      const p = oppHitPulse;
      const squash = 1 + Math.sin(p * Math.PI) * 0.16;
      oppModelRoot.scale.set(1 / Math.sqrt(squash), squash, 1 / Math.sqrt(squash));
      oppModelRoot.rotation.z = -p * 0.16;
      oppModelRoot.position.x = oppBaseX + p * 0.12;
    } else {
      oppModelRoot.scale.set(1, 1, 1);
      oppModelRoot.rotation.z = 0;
      oppModelRoot.position.x = oppBaseX;
    }
    // 对手高连击摇晃
    if (net.oppCombo >= 12 && !net.oppKo) {
      oppModelRoot.rotation.z += Math.sin(t * 18) * 0.06;
    }
    // 对手表情
    if (oppFacePulse > 0) {
      oppFacePulse = Math.max(0, oppFacePulse - dt * 2.2);
      setOppFace('Surprised', oppFacePulse);
      setOppFace('Angry', oppFacePulse * 0.5);
      if (oppFacePulse === 0) clearOppFaces();
    }
    // 对手 KO
    if (oppKoAnim > 0) {
      oppKoAnim = Math.min(1, oppKoAnim + dt * 2);
      const e = 1 - Math.pow(1 - oppKoAnim, 3);
      oppModelRoot.rotation.z = -e * 1.2;
      oppModelRoot.position.y = -e * 0.5;
    } else if (!net.oppKo) {
      oppModelRoot.position.y = 0;
    }
  }

  renderer.render(scene, camera);
}

/* 触发受击的 3D 反馈 */
function triggerHit3d() {
  hitPulse = 1;
  facePulse = 1;
}

/* ============================================================
   玩法逻辑
   ============================================================ */
function hit() {
  if (ko) return;
  // 联机对战中：比赛未开始时禁止点击结算伤害
  if (net.active && net.phase !== 'playing') return;
  const now = performance.now();

  if (lastClickAt && now - lastClickAt < 2500) {
    intervals.push(now - lastClickAt);
    if (intervals.length > 8) intervals.shift();
  }
  lastClickAt = now;

  if (now - lastHitAt < 1500) combo++;
  else combo = 1;
  lastHitAt = now;
  clearTimeout(comboTimer);
  comboTimer = setTimeout(() => { combo = 0; updateHud(); }, 1500);

  const lvl = comboLevel(combo);
  const iv = clickInterval();
  const speedBonus = Math.round((600 - iv) / 60);
  const base = 5 + speedBonus + Math.floor(combo / 5);
  const crit = combo >= 10 && Math.random() < 0.35;
  const dmg = Math.max(1, Math.round(base * lvl.mult * (crit ? 2 : 1)));

  if (net.active) {
    if (net.mode === 'public') {
      // 公网：房主本地结算并广播；加入者只上报伤害、以房主 state 为准
      if (net.isHost) {
        score += dmg;
        hp = Math.max(0, hp - dmg);
        brokerBroadcastState();
      } else {
        // 加入者：本地即时反馈，权威值随后由房主 state 覆盖
        score += dmg;
        myScoreText.textContent = score;
        brokerSend({ t: 'hit', playerId: net.playerId, dmg });
      }
    } else {
      // 局域网：分数/血量以服务端广播为准，本地只上报伤害
      apiPost('/api/hit', { roomId: net.roomId, playerId: net.playerId, dmg }).catch(() => {});
      myScoreText.textContent = score;
    }
  } else {
    score += dmg;
    hp -= dmg;
  }

  // 木棒挥击
  const swing = Math.max(90, Math.min(260, iv * 0.42));
  bat.style.setProperty('--swing', swing + 'ms');
  bat.classList.remove('swing');
  void bat.offsetWidth;
  bat.classList.add('swing');

  // 联机：广播击打特效给对手（让对方看到我的 Q 弹 + 木棒）
  if (net.active && net.mode === 'public') {
    brokerSend({ t: 'hitFx', playerId: net.playerId, dmg, crit, combo, swingMs: swing });
    if (!window._hitFxLogged) { window._hitFxLogged = true; console.log('[动画] 已发送 hitFx'); }
  }

  // 容器弹跳（照片模式可见）+ 3D 模型受击脉冲
  character.classList.remove('hurt', 'hit-bounce');
  void character.offsetWidth;
  character.classList.add('hurt', 'hit-bounce');
  clearTimeout(hurtTimer);
  hurtTimer = setTimeout(() => character.classList.remove('hurt', 'hit-bounce'), 460);
  triggerHit3d();

  spawnDamage(dmg, crit);
  playSound(180 + (crit ? 200 : 0), 0.12, 'square');
  updateHud();

  if (hp <= 0 && !net.active) {
    hp = 0;
    ko = true;
    clearTimeout(hurtTimer);
    character.classList.remove('hit-bounce');
    character.classList.add('ko');
    koAnim = 0.001;
    playSound(120, 0.5, 'sawtooth');
    updateHud();
  }
}

function reset() {
  hp = maxHp;
  score = 0;
  combo = 0;
  intervals = [];
  lastClickAt = 0;
  lastHitAt = 0;
  ko = false;
  koAnim = 0;
  hitPulse = 0;
  facePulse = 0;
  clearTimeout(comboTimer);
  clearTimeout(hurtTimer);
  character.classList.remove('hurt', 'hit-bounce', 'ko');
  character.style.transform = '';
  effects.innerHTML = '';
  if (modelRoot) {
    modelRoot.rotation.z = 0;
    modelRoot.position.set(0, 0, 0);
    modelRoot.scale.set(1, 1, 1);
  }
  clearFaces();
  updateHud();
}

/* ---------- 血量自选 ---------- */
function refreshPresetHighlight() {
  hpPresetBtns.forEach((btn) => btn.classList.toggle('active', Number(btn.dataset.hp) === maxHp));
}
function applyHp(value) {
  if (net.active) { hpSetupStatus.textContent = '联机对战中血量由服务器统一设定'; return false; }
  const n = Math.round(Number(value));
  if (!isFinite(n) || n < 1 || n > 100000) {
    hpSetupStatus.textContent = '请输入 1～100000 之间的数字';
    return false;
  }
  maxHp = n;
  reset();
  refreshPresetHighlight();
  hpSetupStatus.textContent = '本局血量已设为 ' + n + '，开打吧！';
  hpPanel.classList.add('hidden');
  return true;
}
hpSetupBtn.addEventListener('click', () => hpPanel.classList.toggle('hidden'));
hpPresetBtns.forEach((btn) => btn.addEventListener('click', () => applyHp(btn.dataset.hp)));
hpApplyBtn.addEventListener('click', () => applyHp(hpCustomInput.value));
hpCustomInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') applyHp(hpCustomInput.value); });
refreshPresetHighlight();

/* ---------- 照片压缩 ---------- */
function compressImage(file, done) {
  if (!file || !/^image\//.test(file.type)) { done(null, '这不是图片文件哦'); return; }
  let reader;
  try { reader = new FileReader(); }
  catch (e) { done(null, '浏览器不支持读取图片'); return; }
  reader.onerror = () => done(null, '图片读取失败，请换一张试试');
  reader.onload = () => {
    const img = new Image();
    img.onerror = () => done(null, '图片解码失败，请换一张试试');
    img.onload = () => {
      try {
        const maxSide = 512;
        const scale = Math.min(1, maxSide / Math.max(img.width, img.height));
        const w = Math.max(1, Math.round(img.width * scale));
        const h = Math.max(1, Math.round(img.height * scale));
        const cv = document.createElement('canvas');
        cv.width = w; cv.height = h;
        cv.getContext('2d').drawImage(img, 0, 0, w, h);
        done(cv.toDataURL('image/jpeg', 0.8), null);
      } catch (e) { done(null, '图片处理失败，请换一张试试'); }
    };
    img.src = reader.result;
  };
  reader.readAsDataURL(file);
}

function applyPhoto() {
  const hasPhoto = !!photoDataUrl;
  if (hasPhoto) charPhoto.src = photoDataUrl;
  character.classList.toggle('mode-photo', hasPhoto);
  // 照片模式下隐藏自己的 3D 模型，避免与照片重叠
  if (modelRoot) modelRoot.visible = !hasPhoto;
  photoStatus.textContent = hasPhoto
    ? '已切换为 2D 照片模式（受击效果照常，对手也能看到）'
    : '上传照片后切换为 2D 照片模式；点「恢复默认」回到 3D 角色～';
}

/* 应用对手照片：有照片则显示照片、隐藏对手 3D 模型；无则显示 3D 模型 */
function applyOppPhoto() {
  const hasPhoto = !!net.oppPhoto;
  if (hasPhoto) oppPhoto.src = net.oppPhoto;
  else oppPhoto.removeAttribute('src');
  oppCharacter.classList.toggle('mode-photo', hasPhoto);
  // 对手用照片时隐藏他的 3D 模型
  oppModelRoot.visible = !!(net.active && net.phase === 'playing') && !hasPhoto;
}
try {
  const saved = localStorage.getItem(PHOTO_KEY);
  if (saved && /^data:image\//.test(saved)) photoDataUrl = saved;
} catch (e) {}
applyPhoto();

photoInput.addEventListener('change', () => {
  const file = photoInput.files && photoInput.files[0];
  if (!file) return;
  photoStatus.textContent = '正在处理照片...';
  compressImage(file, (dataUrl, err) => {
    if (err) { photoStatus.textContent = err; return; }
    photoDataUrl = dataUrl;
    try { localStorage.setItem(PHOTO_KEY, dataUrl); }
    catch (e) { photoStatus.textContent = '图片太大，本次可用但无法保存（刷新后会丢失）'; }
    applyPhoto();
    // 联机时广播照片给对手
    if (net.active && net.mode === 'public') {
      brokerSend({ t: 'photo', playerId: net.playerId, photo: photoDataUrl });
    }
  });
});
restoreDefaultBtn.addEventListener('click', () => {
  photoDataUrl = null;
  try { localStorage.removeItem(PHOTO_KEY); } catch (e) {}
  charPhoto.removeAttribute('src');
  photoInput.value = '';
  applyPhoto();
  photoStatus.textContent = '已回到 3D 角色';
  // 联机时通知对手清除照片
  if (net.active && net.mode === 'public') {
    brokerSend({ t: 'photo', playerId: net.playerId, photo: null });
  }
});

/* ---------- 模型切换 ---------- */
modelSelect.addEventListener('change', () => {
  loadModel(modelSelect.value);
  // 联机时广播自己的模型选择
  if (net.active && net.mode === 'public') {
    brokerSend({ t: 'model', playerId: net.playerId, model: modelSelect.value });
  }
});

/* ---------- 输入绑定 ---------- */
arena.addEventListener('pointerdown', hit);
$('hitBtn').addEventListener('click', hit);
$('resetBtn').addEventListener('click', reset);
document.addEventListener('keydown', (e) => { if (e.code === 'Space') { e.preventDefault(); hit(); } });

/* ---------- 启动 ---------- */
if (initScene()) loadModel(modelSelect.value);
updateHud();

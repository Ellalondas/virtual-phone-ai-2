/**
 * Virtual Phone AI — Real-Time WebSocket Server
 *
 * Bridges:
 *   Twilio Media Stream  →  Deepgram (transcription)  →  Claude (suggestions)  →  WP Admin (live coach)
 *
 * Deploy on Railway / Render / any VPS with Node 18+
 * Set env vars: DEEPGRAM_API_KEY, CLAUDE_API_KEY, WP_REST_URL, INTERNAL_SECRET
 */

const http      = require('http');
const WebSocket = require('ws');
const { createClient, LiveTranscriptionEvents } = require('@deepgram/sdk');
const Anthropic  = require('@anthropic-ai/sdk');
const fetch      = (...args) => import('node-fetch').then(m => m.default(...args));

const PORT           = process.env.PORT || 3001;
const DG_KEY         = process.env.DEEPGRAM_API_KEY;
const CLAUDE_KEY     = process.env.CLAUDE_API_KEY;
const WP_REST        = (process.env.WP_REST_URL || '').replace(/\/$/, '');
const INT_SECRET     = process.env.INTERNAL_SECRET || '';

const dg     = createClient(DG_KEY);
const claude = new Anthropic({ apiKey: CLAUDE_KEY });

/* ── In-memory call state ──────────────────────────────────── */
const calls = new Map();
// calls[sid] = { transcripts:[], coachClients:Set, twilioWs, dgConn, sequence:0 }

function getCall(sid) {
    if (!calls.has(sid)) {
        calls.set(sid, { transcripts: [], coachClients: new Set(), twilioWs: null, dgConn: null, sequence: 0 });
    }
    return calls.get(sid);
}

/* ── HTTP server (health + Twilio WebSocket upgrade) ──────── */
const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Virtual Phone AI WS Server OK');
});

const wss = new WebSocket.Server({ server, path: '/' });

wss.on('connection', (ws, req) => {
    const url  = req.url || '';

    // Twilio Media Stream path: /stream/{callSid}
    if (url.startsWith('/stream/')) {
        const sid = url.replace('/stream/', '').split('?')[0];
        console.log(`[Twilio] Media stream connected: ${sid}`);
        handleTwilioStream(ws, sid);
        return;
    }

    // Admin Live Coach path: /coach/{callSid}
    if (url.startsWith('/coach/')) {
        const sid = url.replace('/coach/', '').split('?')[0];
        console.log(`[Coach] Client connected: ${sid}`);
        handleCoachClient(ws, sid);
        return;
    }

    ws.close(4001, 'Unknown path');
});

/* ══════════════════════════════════════════════════════════════
   TWILIO MEDIA STREAM HANDLER
   ══════════════════════════════════════════════════════════════ */
function handleTwilioStream(ws, sid) {
    const call = getCall(sid);
    call.twilioWs = ws;

    let dgConn = null;

    ws.on('message', (raw) => {
        let msg;
        try { msg = JSON.parse(raw); } catch { return; }

        if (msg.event === 'start') {
            // Twilio stream started — connect to Deepgram
            dgConn = startDeepgram(sid, msg.start?.customParameters?.call_sid || sid);
            call.dgConn = dgConn;
        }

        if (msg.event === 'media' && dgConn && dgConn.getReadyState() === 1) {
            // Forward mulaw audio to Deepgram
            const audio = Buffer.from(msg.media.payload, 'base64');
            dgConn.send(audio);
        }

        if (msg.event === 'stop') {
            console.log(`[Twilio] Stream stopped: ${sid}`);
            if (dgConn) dgConn.finish();
            onCallEnded(sid);
        }
    });

    ws.on('close', () => {
        if (dgConn) dgConn.finish();
        onCallEnded(sid);
    });
}

/* ── Deepgram live transcription ────────────────────────────── */
function startDeepgram(sid, callSid) {
    const conn = dg.listen.live({
        model:         'nova-2-phonecall',
        encoding:      'mulaw',
        sample_rate:   8000,
        channels:      2,                  // Twilio sends both tracks interleaved
        multichannel:  true,
        diarize:       true,
        smart_format:  true,
        punctuate:     true,
        interim_results: false,
    });

    conn.on(LiveTranscriptionEvents.Open, () => {
        console.log(`[Deepgram] Connected for ${sid}`);
    });

    conn.on(LiveTranscriptionEvents.Transcript, async (data) => {
        const alt = data.channel?.alternatives?.[0];
        if (!alt?.transcript) return;

        const transcript = alt.transcript.trim();
        if (!transcript) return;

        // Determine speaker: channel 0 = inbound (customer), channel 1 = outbound (agent)
        const channelIndex = data.channel_index?.[0] ?? 0;
        const speaker      = channelIndex === 1 ? 'agent' : 'customer';
        const call         = getCall(sid);

        call.sequence++;
        const line = { speaker, content: transcript, sequence: call.sequence };
        call.transcripts.push(line);

        console.log(`[${speaker.toUpperCase()}] ${transcript}`);

        // Broadcast to coach clients
        broadcastToCoach(sid, { type: 'transcript', ...line });

        // Save to WordPress
        await saveTranscriptToWP(callSid, speaker, transcript, call.sequence);

        // Get Claude suggestions every 2 customer utterances (don't spam)
        const customerCount = call.transcripts.filter(t => t.speaker === 'customer').length;
        if (speaker === 'customer' && customerCount % 2 === 0) {
            await generateSuggestions(sid, callSid, call.transcripts);
        }
    });

    conn.on(LiveTranscriptionEvents.Error, (err) => {
        console.error('[Deepgram] Error:', err);
    });

    return conn;
}

/* ── Claude suggestion generator ───────────────────────────── */
async function generateSuggestions(sid, callSid, transcripts) {
    try {
        const recentLines = transcripts.slice(-12); // last 12 lines for context
        const conversation = recentLines.map(t => `[${t.speaker}]: ${t.content}`).join('\n');

        const prompt = `You are a real-time sales/support call coach. The agent is currently on a call. 
Based on the conversation so far, generate 4-5 concise bullet-point suggestions for what the agent should say or do NEXT.
Be specific, actionable, and relevant to what the customer just said.
Return ONLY a JSON array of strings. No preamble, no markdown.

CONVERSATION:
${conversation}

Respond with: ["suggestion 1", "suggestion 2", ...]`;

        const response = await claude.messages.create({
            model: 'claude-sonnet-4-20250514',
            max_tokens: 500,
            messages: [{ role: 'user', content: prompt }],
        });

        const raw     = response.content[0]?.text || '[]';
        const cleaned = raw.replace(/```json|```/g, '').trim();
        const bullets = JSON.parse(cleaned);

        // Broadcast to coach clients
        broadcastToCoach(sid, { type: 'suggestion', bullets });

        // Save to WordPress
        await saveSuggestionToWP(callSid, bullets, conversation);

    } catch (err) {
        console.error('[Claude] Suggestion error:', err.message);
    }
}

/* ── Call ended: trigger Claude outcome analysis ────────────── */
async function onCallEnded(sid) {
    const call = calls.get(sid);
    if (!call) return;

    console.log(`[Call] Ended: ${sid} — ${call.transcripts.length} lines`);

    try {
        const res = await fetch(`${WP_REST}/wp-json/vpai/v1/call/analyze`, {
            method:  'POST',
            headers: {
                'Content-Type':  'application/json',
                'X-VPAI-Secret': INT_SECRET,
            },
            body: JSON.stringify({ call_sid: sid }),
        });
        const analysis = await res.json();

        // Broadcast outcome to coach
        broadcastToCoach(sid, { type: 'call_ended', ...analysis });

    } catch (err) {
        console.error('[WP] Analyze call error:', err.message);
        broadcastToCoach(sid, { type: 'call_ended', outcome: 'unknown' });
    }

    // Cleanup after 5 min
    setTimeout(() => calls.delete(sid), 5 * 60 * 1000);
}

/* ══════════════════════════════════════════════════════════════
   COACH CLIENT HANDLER (WP Admin live coach tab)
   ══════════════════════════════════════════════════════════════ */
function handleCoachClient(ws, sid) {
    const call = getCall(sid);
    call.coachClients.add(ws);

    // Send existing transcript on connect
    if (call.transcripts.length > 0) {
        ws.send(JSON.stringify({ type: 'history', transcripts: call.transcripts }));
    }

    ws.on('close', () => {
        call.coachClients.delete(ws);
    });
}

function broadcastToCoach(sid, data) {
    const call = calls.get(sid);
    if (!call) return;
    const msg = JSON.stringify(data);
    call.coachClients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) client.send(msg);
    });
}

/* ── WordPress REST helpers ─────────────────────────────────── */
async function saveTranscriptToWP(callSid, speaker, content, sequence) {
    if (!WP_REST) return;
    try {
        await fetch(`${WP_REST}/wp-json/vpai/v1/call/transcript`, {
            method:  'POST',
            headers: { 'Content-Type': 'application/json' },
            body:    JSON.stringify({ call_sid: callSid, speaker, content, sequence }),
        });
    } catch (err) {
        console.error('[WP] Transcript save error:', err.message);
    }
}

async function saveSuggestionToWP(callSid, bullets, context) {
    if (!WP_REST) return;
    try {
        const { default: f } = await import('node-fetch');
        await f(`${WP_REST}/wp-json/vpai/v1/live/${callSid}/suggestions`, {
            method:  'POST',
            headers: { 'Content-Type': 'application/json', 'X-VPAI-Secret': INT_SECRET },
            body:    JSON.stringify({ suggestion: JSON.stringify(bullets), context }),
        });
    } catch { /* non-critical */ }
}

/* ── Start ────────────────────────────────────────────────────── */
server.listen(PORT, () => {
    console.log(`\n🎧 Virtual Phone AI WebSocket Server`);
    console.log(`   Listening on port ${PORT}`);
    console.log(`   Twilio stream:   ws://host:${PORT}/stream/{callSid}`);
    console.log(`   Coach client:    ws://host:${PORT}/coach/{callSid}\n`);
});
